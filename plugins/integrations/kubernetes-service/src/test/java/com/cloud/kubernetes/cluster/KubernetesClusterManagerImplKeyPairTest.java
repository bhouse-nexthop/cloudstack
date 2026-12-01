/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.cloud.kubernetes.cluster;

import java.lang.reflect.Field;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.cloudstack.acl.ApiKeyPairVO;
import org.apache.cloudstack.acl.RolePermissionEntity;
import org.apache.cloudstack.acl.RoleService;
import org.apache.cloudstack.acl.apikeypair.ApiKeyPairPermission;
import org.apache.cloudstack.acl.apikeypair.ApiKeyPair;
import org.apache.cloudstack.acl.dao.ApiKeyPairDao;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.BaseCmd;
import org.apache.cloudstack.api.command.admin.user.RegisterUserKeysCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.RotateKubernetesClusterKeysCmd;
import org.apache.cloudstack.context.CallContext;
import org.apache.cloudstack.framework.config.ConfigKey;
import org.apache.commons.codec.digest.DigestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.mockito.junit.MockitoJUnitRunner;

import com.cloud.exception.InvalidParameterValueException;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterActionWorker;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDetailsDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterMigrationDao;
import com.cloud.kubernetes.cluster.migrations.OwnApiKeyPairMigration;
import com.cloud.user.Account;
import com.cloud.user.AccountManager;
import com.cloud.user.AccountService;
import com.cloud.user.AccountVO;
import com.cloud.user.User;
import com.cloud.user.UserAccount;
import com.cloud.user.UserVO;
import com.cloud.user.dao.AccountDao;
import com.cloud.user.dao.UserDao;
import com.cloud.utils.db.GlobalLock;
import com.cloud.utils.exception.CloudRuntimeException;

@RunWith(MockitoJUnitRunner.class)
public class KubernetesClusterManagerImplKeyPairTest {

    private static final long CLUSTER_ID = 10L;
    private static final long ROLE_ID = 4L;
    private static final String STORED = KubernetesClusterActionWorker.SECRET_STORED + "\n";
    private static final String RESTARTED = STORED + KubernetesClusterActionWorker.COMPONENTS_RESTARTED + "\n";
    private static final String LEGACY_HASH = DigestUtils.sha256Hex("api-1");

    @Mock
    KubernetesClusterDao kubernetesClusterDao;
    @Mock
    KubernetesClusterDetailsDao kubernetesClusterDetailsDao;
    @Mock
    AccountService accountService;
    @Mock
    AccountManager accountManager;
    @Mock
    RoleService roleService;
    @Mock
    ApiKeyPairDao apiKeyPairDao;
    @Mock
    KubernetesClusterMigrationDao kubernetesClusterMigrationDao;
    @Mock
    AccountDao accountDao;
    @Mock
    UserDao userDao;

    @Spy
    @InjectMocks
    KubernetesClusterManagerImpl kubernetesClusterManager;

    @Mock
    KubernetesClusterVO kubernetesCluster;
    @Mock
    Account serviceAccount;

    @Before
    public void setUp() throws Exception {
        Field enabled = ConfigKey.class.getDeclaredField("_defaultValue");
        enabled.setAccessible(true);
        enabled.set(KubernetesClusterService.KubernetesServiceEnabled, "true");
        Mockito.when(kubernetesCluster.getId()).thenReturn(CLUSTER_ID);
    }

    private void mockRoleAllowingAllBut(String... deniedApis) {
        Mockito.when(serviceAccount.getRoleId()).thenReturn(ROLE_ID);
        RolePermissionEntity allow = Mockito.mock(RolePermissionEntity.class);
        Mockito.when(allow.getPermission()).thenReturn(RolePermissionEntity.Permission.ALLOW);
        Map<String, RolePermissionEntity> permissions = new HashMap<>();
        for (Class<?> api : KubernetesClusterManagerImpl.CLUSTER_KEY_PAIR_ALLOWED_APIS) {
            permissions.put(BaseCmd.getCommandNameByClass(api), allow);
        }
        for (Class<?> api : KubernetesClusterManagerImpl.CSI_KEY_PAIR_ALLOWED_APIS) {
            permissions.put(BaseCmd.getCommandNameByClass(api), allow);
        }
        for (String api : deniedApis) {
            permissions.remove(api);
        }
        Mockito.when(roleService.getRoleRulesAndPermissions(Mockito.any())).thenReturn(permissions);
    }

    private ApiKeyPair mockKeyPair(long id) {
        ApiKeyPair keyPair = Mockito.mock(ApiKeyPair.class);
        Mockito.lenient().when(keyPair.getId()).thenReturn(id);
        Mockito.lenient().when(keyPair.getApiKey()).thenReturn("api-" + id);
        Mockito.lenient().when(keyPair.getSecretKey()).thenReturn("secret-" + id);
        return keyPair;
    }

    private ApiKeyPair mockCurrentKeyPair(long id) {
        ApiKeyPair keyPair = mockKeyPair(id);
        Mockito.when(kubernetesClusterDetailsDao.findDetail(CLUSTER_ID, KubernetesClusterManagerImpl.KEY_PAIR_ID_DETAIL))
                .thenReturn(new KubernetesClusterDetailsVO(CLUSTER_ID, KubernetesClusterManagerImpl.KEY_PAIR_ID_DETAIL, String.valueOf(id), false));
        Mockito.when(accountService.getKeyPairById(id)).thenReturn(keyPair);
        return keyPair;
    }

    private RotateKubernetesClusterKeysCmd mockRotateCmd(KubernetesCluster.State state) {
        RotateKubernetesClusterKeysCmd cmd = Mockito.mock(RotateKubernetesClusterKeysCmd.class);
        Mockito.when(cmd.getId()).thenReturn(CLUSTER_ID);
        Mockito.when(cmd.getActualCommandName()).thenReturn(BaseCmd.getCommandNameByClass(RotateKubernetesClusterKeysCmd.class));
        Mockito.when(kubernetesClusterDao.findById(CLUSTER_ID)).thenReturn(kubernetesCluster);
        Mockito.when(kubernetesCluster.getClusterType()).thenReturn(KubernetesCluster.ClusterType.CloudManaged);
        Mockito.when(kubernetesCluster.getState()).thenReturn(state);
        return cmd;
    }

    private void rotate(RotateKubernetesClusterKeysCmd cmd) {
        rotate(cmd, true);
    }

    private void rotate(RotateKubernetesClusterKeysCmd cmd, boolean locked) {
        GlobalLock lock = Mockito.mock(GlobalLock.class);
        Mockito.lenient().when(lock.lock(KubernetesClusterManagerImpl.KEY_ROTATION_LOCK_TIMEOUT)).thenReturn(locked);
        try (MockedStatic<CallContext> callContext = Mockito.mockStatic(CallContext.class);
             MockedStatic<GlobalLock> lockMock = Mockito.mockStatic(GlobalLock.class)) {
            callContext.when(CallContext::current).thenReturn(Mockito.mock(CallContext.class));
            lockMock.when(() -> GlobalLock.getInternLock(KubernetesClusterManagerImpl.KEY_ROTATION_LOCK + CLUSTER_ID)).thenReturn(lock);
            kubernetesClusterManager.rotateKubernetesClusterKeys(cmd);
        } finally {
            // a request refused before the rotation never takes the lock
            // a lock taken is released, once per time it was taken (reading what the cluster held takes it again)
            long taken = Mockito.mockingDetails(lock).getInvocations().stream().filter(i -> i.getMethod().getName().equals("lock")).count();
            if (taken > 0) {
                Mockito.verify(lock, Mockito.times(locked ? (int) taken : 0)).unlock();
                Mockito.verify(lock, Mockito.times((int) taken)).releaseRef();
            }
        }
    }

    @Test
    public void testRotateRefusesWhileAnotherRotationOfTheClusterRuns() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);

        Assert.assertThrows(CloudRuntimeException.class, () -> rotate(cmd, false));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).createKubernetesClusterKeyPair(Mockito.any());
    }

    @Test
    public void testKeyPairAllowedApisLeaveOutVolumeApisWithoutCsi() {
        mockRoleAllowingAllBut();
        List<String> apis = kubernetesClusterManager.getKeyPairAllowedApis(kubernetesCluster, serviceAccount);
        Assert.assertTrue(apis.containsAll(List.of("createLoadBalancerRule", "listKubernetesClusters", "scaleKubernetesCluster", "queryAsyncJobResult")));
        Assert.assertEquals(KubernetesClusterManagerImpl.CLUSTER_KEY_PAIR_ALLOWED_APIS.size(), apis.size());
        Assert.assertFalse(apis.contains("createVolume"));
        Assert.assertFalse(apis.contains("listZones"));
    }

    @Test
    public void testKeyPairAllowedApisIncludeVolumeApisWithCsi() {
        mockRoleAllowingAllBut();
        Mockito.when(kubernetesCluster.isCsiEnabled()).thenReturn(true);
        List<String> apis = kubernetesClusterManager.getKeyPairAllowedApis(kubernetesCluster, serviceAccount);
        Assert.assertTrue(apis.containsAll(List.of("createVolume", "attachVolume", "createSnapshot", "listZones", "createLoadBalancerRule")));
    }

    @Test
    public void testKeyPairAllowedApisLeaveOutApisTheRoleDoesNotAllow() {
        mockRoleAllowingAllBut("listCapabilities", "createLBStickinessPolicy");
        List<String> apis = kubernetesClusterManager.getKeyPairAllowedApis(kubernetesCluster, serviceAccount);
        Assert.assertFalse(apis.contains("listCapabilities"));
        Assert.assertFalse(apis.contains("createLBStickinessPolicy"));
        Assert.assertTrue(apis.contains("createLoadBalancerRule"));
    }

    @Test(expected = CloudRuntimeException.class)
    public void testKeyPairAllowedApisRefuseRoleAllowingNone() {
        Mockito.when(serviceAccount.getRoleId()).thenReturn(ROLE_ID);
        Mockito.when(roleService.getRoleRulesAndPermissions(Mockito.any())).thenReturn(Map.of());
        kubernetesClusterManager.getKeyPairAllowedApis(kubernetesCluster, serviceAccount);
    }

    @Test
    public void testCreateKubernetesClusterKeyPairNamesItAfterClusterAndAllowsOnlyListedApis() {
        Mockito.when(kubernetesCluster.getUuid()).thenReturn("cluster-uuid");
        Mockito.when(kubernetesCluster.getAccountId()).thenReturn(2L);
        Mockito.when(accountService.getActiveAccountById(2L)).thenReturn(serviceAccount);
        Mockito.when(serviceAccount.getType()).thenReturn(Account.Type.NORMAL);
        Mockito.doReturn(7L).when(kubernetesClusterManager).getServiceUserId(serviceAccount, false);
        Mockito.doReturn(List.of("listVirtualMachines", "createLoadBalancerRule")).when(kubernetesClusterManager)
                .getKeyPairAllowedApis(kubernetesCluster, serviceAccount);
        ApiKeyPair keyPair = mockKeyPair(5L);
        ArgumentCaptor<RegisterUserKeysCmd> cmd = ArgumentCaptor.forClass(RegisterUserKeysCmd.class);
        Mockito.when(accountService.createApiKeyAndSecretKey(cmd.capture())).thenReturn(keyPair);

        try (MockedStatic<CallContext> callContext = Mockito.mockStatic(CallContext.class)) {
            Assert.assertEquals(keyPair, kubernetesClusterManager.createKubernetesClusterKeyPair(kubernetesCluster));
            callContext.verify(() -> CallContext.register(User.UID_SYSTEM, Account.ACCOUNT_ID_SYSTEM));
        }

        Assert.assertEquals("cks-cluster-uuid", cmd.getValue().getName());
        Assert.assertEquals(Long.valueOf(7L), cmd.getValue().getUserId());
        Mockito.when(roleService.getRolePermission("ALLOW")).thenReturn(RolePermissionEntity.Permission.ALLOW);
        List<Map<String, Object>> rules = cmd.getValue().getRules();
        Assert.assertEquals(Set.of("listVirtualMachines", "createLoadBalancerRule"), rules.stream()
                .map(rule -> rule.get(ApiConstants.RULE).toString()).collect(Collectors.toSet()));
        Assert.assertTrue(rules.stream().allMatch(rule -> rule.get(ApiConstants.PERMISSION) == RolePermissionEntity.Permission.ALLOW));
    }

    @Test
    public void testRotateRecordsNewKeyPairAndDeletesTheOtherKeyPairsOfCluster() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);
        Mockito.doReturn(LEGACY_HASH).when(kubernetesClusterManager).recordLegacyApiKeyHash(kubernetesCluster);
        ApiKeyPair newKeyPair = mockKeyPair(6L);
        Mockito.doReturn(newKeyPair).when(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);
        Mockito.doReturn(RESTARTED).when(kubernetesClusterManager).updateCloudStackSecret(kubernetesCluster, newKeyPair);
        Mockito.doNothing().when(kubernetesClusterManager).deleteKubernetesClusterKeyPairs(kubernetesCluster, newKeyPair);
        Mockito.when(kubernetesCluster.getAccountId()).thenReturn(ACCOUNT_ID);
        Mockito.doNothing().when(kubernetesClusterManager).markMigrationApplied(CLUSTER_ID, OwnApiKeyPairMigration.ID);
        Mockito.doNothing().when(kubernetesClusterManager).retireSharedKeyPairs(ACCOUNT_ID, LEGACY_HASH);

        rotate(cmd);

        Mockito.verify(kubernetesClusterDetailsDao).addDetail(CLUSTER_ID, KubernetesClusterManagerImpl.KEY_PAIR_ID_DETAIL, "6", false);
        Mockito.verify(kubernetesClusterManager).deleteKubernetesClusterKeyPairs(kubernetesCluster, newKeyPair);
        // off the shared key pair
        InOrder order = Mockito.inOrder(kubernetesClusterManager);
        order.verify(kubernetesClusterManager).markMigrationApplied(CLUSTER_ID, OwnApiKeyPairMigration.ID);
        order.verify(kubernetesClusterManager).retireSharedKeyPairs(ACCOUNT_ID, LEGACY_HASH);
        order.verify(kubernetesClusterManager).deleteKubernetesClusterKeyPairs(kubernetesCluster, newKeyPair);
    }

    @Test
    public void testRotateRecordsTheClusterOffTheSharedKeyPairEvenWhenTheCleanUpFails() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);
        Mockito.doReturn(LEGACY_HASH).when(kubernetesClusterManager).recordLegacyApiKeyHash(kubernetesCluster);
        ApiKeyPair newKeyPair = mockKeyPair(6L);
        Mockito.doReturn(newKeyPair).when(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);
        Mockito.doReturn(RESTARTED).when(kubernetesClusterManager).updateCloudStackSecret(kubernetesCluster, newKeyPair);
        Mockito.when(kubernetesCluster.getAccountId()).thenReturn(ACCOUNT_ID);
        Mockito.doNothing().when(kubernetesClusterManager).markMigrationApplied(CLUSTER_ID, OwnApiKeyPairMigration.ID);
        Mockito.doNothing().when(kubernetesClusterManager).retireSharedKeyPairs(ACCOUNT_ID, LEGACY_HASH);
        Mockito.doThrow(new CloudRuntimeException("failed")).when(kubernetesClusterManager).deleteKubernetesClusterKeyPairs(kubernetesCluster, newKeyPair);

        // a previous key pair still valid is reported
        Assert.assertThrows(CloudRuntimeException.class, () -> rotate(cmd));

        Mockito.verify(kubernetesClusterManager).markMigrationApplied(CLUSTER_ID, OwnApiKeyPairMigration.ID);
        Mockito.verify(kubernetesClusterManager).retireSharedKeyPairs(ACCOUNT_ID, LEGACY_HASH);
    }

    @Test
    public void testRotateKeepsEveryKeyPairWhenSecretIsNotStored() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);
        Mockito.doReturn(LEGACY_HASH).when(kubernetesClusterManager).recordLegacyApiKeyHash(kubernetesCluster);
        ApiKeyPair newKeyPair = mockKeyPair(6L);
        Mockito.doReturn(newKeyPair).when(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);
        Mockito.doReturn(null).when(kubernetesClusterManager).updateCloudStackSecret(kubernetesCluster, newKeyPair);

        Assert.assertThrows(CloudRuntimeException.class, () -> rotate(cmd));

        Mockito.verify(kubernetesClusterDetailsDao, Mockito.never()).addDetail(Mockito.anyLong(), Mockito.anyString(), Mockito.anyString(), Mockito.anyBoolean());
        Mockito.verify(kubernetesClusterManager, Mockito.never()).deleteKubernetesClusterKeyPairs(Mockito.any(), Mockito.any());
        Mockito.verify(kubernetesClusterManager, Mockito.never()).markMigrationApplied(Mockito.anyLong(), Mockito.anyString());
        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRotateRecordsNewKeyPairButKeepsPreviousOnesWhenComponentDoesNotRestart() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);
        Mockito.doReturn(LEGACY_HASH).when(kubernetesClusterManager).recordLegacyApiKeyHash(kubernetesCluster);
        ApiKeyPair newKeyPair = mockKeyPair(6L);
        Mockito.doReturn(newKeyPair).when(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);
        Mockito.doReturn(STORED + "Unable to restart deployment/cloud-controller-manager\n").when(kubernetesClusterManager)
                .updateCloudStackSecret(kubernetesCluster, newKeyPair);

        Assert.assertThrows(CloudRuntimeException.class, () -> rotate(cmd));

        Mockito.verify(kubernetesClusterDetailsDao).addDetail(CLUSTER_ID, KubernetesClusterManagerImpl.KEY_PAIR_ID_DETAIL, "6", false);
        Mockito.verify(kubernetesClusterManager, Mockito.never()).deleteKubernetesClusterKeyPairs(Mockito.any(), Mockito.any());
        Mockito.verify(kubernetesClusterManager, Mockito.never()).markMigrationApplied(Mockito.anyLong(), Mockito.anyString());
        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRotateDeletesNewKeyPairOfClusterBeingDeleted() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);
        Mockito.doReturn(LEGACY_HASH).when(kubernetesClusterManager).recordLegacyApiKeyHash(kubernetesCluster);
        ApiKeyPair newKeyPair = mockKeyPair(6L);
        KubernetesClusterVO destroying = Mockito.mock(KubernetesClusterVO.class);
        Mockito.when(destroying.getState()).thenReturn(KubernetesCluster.State.Destroying);
        Mockito.when(kubernetesClusterDao.findById(CLUSTER_ID)).thenReturn(kubernetesCluster, destroying);
        Mockito.doReturn(newKeyPair).when(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);

        Assert.assertThrows(CloudRuntimeException.class, () -> rotate(cmd));

        Mockito.verify(accountService).deleteApiKey(newKeyPair);
        Mockito.verify(kubernetesClusterManager, Mockito.never()).updateCloudStackSecret(Mockito.any(), Mockito.any());
        Mockito.verify(kubernetesClusterDetailsDao, Mockito.never()).addDetail(Mockito.anyLong(), Mockito.anyString(), Mockito.anyString(), Mockito.anyBoolean());
    }

    private UserAccount mockServiceUser(String username, long accountId) {
        Mockito.when(serviceAccount.getDomainId()).thenReturn(1L);
        UserAccount user = Mockito.mock(UserAccount.class);
        Mockito.lenient().when(user.getId()).thenReturn(7L);
        Mockito.when(user.getAccountId()).thenReturn(accountId);
        Mockito.when(accountService.getActiveUserAccount(username, 1L)).thenReturn(user);
        return user;
    }

    @Test
    public void testGetServiceUserIdOfAccountNamedLikeProjectServiceAccountIsItsKubeadminUser() {
        Mockito.when(serviceAccount.getAccountName()).thenReturn("kubeadmin-1234abcd");
        Mockito.when(serviceAccount.getId()).thenReturn(2L);
        mockServiceUser("kubeadmin-1234abcd-kubeadmin", 2L);

        Assert.assertEquals(7L, kubernetesClusterManager.getServiceUserId(serviceAccount, false));
    }

    @Test
    public void testGetServiceUserIdOfProjectIsUserNamedAsItsServiceAccount() {
        Mockito.when(serviceAccount.getAccountName()).thenReturn("kubeadmin-1234abcd");
        Mockito.when(serviceAccount.getId()).thenReturn(3L);
        mockServiceUser("kubeadmin-1234abcd", 3L);

        Assert.assertEquals(7L, kubernetesClusterManager.getServiceUserId(serviceAccount, true));
    }

    @Test
    public void testGetServiceUserIdRefusesUserOfAnotherAccount() {
        Mockito.when(serviceAccount.getAccountName()).thenReturn("alice");
        Mockito.when(serviceAccount.getId()).thenReturn(2L);
        mockServiceUser("alice-kubeadmin", 9L);

        Assert.assertThrows(CloudRuntimeException.class, () -> kubernetesClusterManager.getServiceUserId(serviceAccount, false));
    }

    @Test
    public void testRotateRefusesClusterThatIsNotRunning() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Stopped);

        Assert.assertThrows(InvalidParameterValueException.class, () -> rotate(cmd));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).createKubernetesClusterKeyPair(Mockito.any());
    }

    private ApiKeyPairVO mockKeyPairVO(long id) {
        ApiKeyPairVO keyPair = Mockito.mock(ApiKeyPairVO.class);
        Mockito.when(keyPair.getId()).thenReturn(id);
        Mockito.lenient().when(keyPair.getApiKey()).thenReturn("api-" + id);
        return keyPair;
    }

    @Test
    public void testDeleteKubernetesClusterKeyPairsDeletesKeyPairsNamedAfterClusterButTheOneKept() {
        Mockito.when(kubernetesCluster.getUuid()).thenReturn("cluster-uuid");
        ApiKeyPairVO previous = mockKeyPairVO(5L);
        ApiKeyPairVO kept = mockKeyPairVO(6L);
        Mockito.when(apiKeyPairDao.listByName("cks-cluster-uuid")).thenReturn(List.of(previous, kept));

        kubernetesClusterManager.deleteKubernetesClusterKeyPairs(kubernetesCluster, mockKeyPair(6L));

        Mockito.verify(accountService).deleteApiKey(previous);
        Mockito.verify(accountService, Mockito.never()).deleteApiKey(kept);
    }

    @Test
    public void testDeleteKubernetesClusterKeyPairsWithoutOneToKeepDeletesAllOfCluster() {
        Mockito.when(kubernetesCluster.getUuid()).thenReturn("cluster-uuid");
        ApiKeyPairVO keyPair = Mockito.mock(ApiKeyPairVO.class);
        Mockito.when(apiKeyPairDao.listByName("cks-cluster-uuid")).thenReturn(List.of(keyPair));

        kubernetesClusterManager.deleteKubernetesClusterKeyPairs(kubernetesCluster, null);

        Mockito.verify(accountService).deleteApiKey(keyPair);
    }

    @Test
    public void testCreateKubernetesClusterKeysReusesKeyPairOfEarlierStart() {
        mockCurrentKeyPair(5L);

        Assert.assertArrayEquals(new String[]{"api-5", "secret-5"}, kubernetesClusterManager.createKubernetesClusterKeys(kubernetesCluster));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).createKubernetesClusterKeyPair(Mockito.any());
    }

    private static final long ACCOUNT_ID = 2L;
    private static final long SERVICE_USER_ID = 7L;
    private static final long SERVICE_ACCOUNT_ID = 8L;

    private KubernetesClusterVO mockAccountCluster(long id, boolean migrated) {
        return mockCluster(id, ACCOUNT_ID, migrated);
    }

    private KubernetesClusterVO mockCluster(long id, long accountId, boolean migrated) {
        KubernetesClusterVO cluster = Mockito.mock(KubernetesClusterVO.class);
        Mockito.lenient().when(cluster.getId()).thenReturn(id);
        Mockito.lenient().when(cluster.getAccountId()).thenReturn(accountId);
        Mockito.lenient().when(cluster.getClusterType()).thenReturn(KubernetesCluster.ClusterType.CloudManaged);
        Mockito.lenient().when(cluster.getName()).thenReturn("cluster" + id);
        Mockito.lenient().when(kubernetesClusterMigrationDao.findByClusterIdAndMigrationId(id, OwnApiKeyPairMigration.ID))
                .thenReturn(migrated ? Mockito.mock(KubernetesClusterMigrationVO.class) : null);
        return cluster;
    }

    private Account mockActiveOwner(Account.Type type) {
        Account owner = Mockito.mock(Account.class);
        Mockito.when(owner.getType()).thenReturn(type);
        Mockito.lenient().when(owner.getId()).thenReturn(ACCOUNT_ID);
        Mockito.when(accountService.getActiveAccountById(ACCOUNT_ID)).thenReturn(owner);
        return owner;
    }

    private AccountVO mockAccountOfType(long id, Account.Type type) {
        AccountVO account = Mockito.mock(AccountVO.class);
        Mockito.when(account.getType()).thenReturn(type);
        Mockito.lenient().when(account.getId()).thenReturn(id);
        Mockito.when(accountDao.findByIdIncludingRemoved(id)).thenReturn(account);
        return account;
    }

    private ApiKeyPairVO mockServiceUserKeyPair(long id, String name, boolean hasRules) {
        ApiKeyPairVO keyPair = mockKeyPairVO(id);
        Mockito.when(apiKeyPairDao.listByUserIdAndName(SERVICE_USER_ID, name)).thenReturn(List.of(keyPair));
        Mockito.doReturn(hasRules ? List.of(Mockito.mock(ApiKeyPairPermission.class)) : List.of())
                .when(accountService).getAllExplicitKeyPairPermissions(id);
        return keyPair;
    }

    @Test
    public void testRetireSharedKeyPairsKeepsSharedKeyPairWhileAnotherClusterMayUseIt() {
        Account owner = mockActiveOwner(Account.Type.PROJECT);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        mockServiceUserKeyPair(1L, "Active key pair", false);
        List<KubernetesClusterVO> clusters = List.of(mockAccountCluster(CLUSTER_ID, true), mockAccountCluster(11L, false));
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
        Mockito.verify(kubernetesClusterDao).listAll();
    }

    @Test
    public void testRetireSharedKeyPairsDeletesOnlyTheRulelessKeyPairsOlderVersionsMadeOnceEveryClusterIsMigrated() {
        Account owner = mockActiveOwner(Account.Type.PROJECT);
        List<KubernetesClusterVO> clusters = List.of(mockAccountCluster(CLUSTER_ID, true), mockAccountCluster(11L, true));
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        ApiKeyPairVO upgraded = mockServiceUserKeyPair(1L, "Active key pair", false);
        ApiKeyPairVO restricted = mockServiceUserKeyPair(2L, String.valueOf(SERVICE_USER_ID), true);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService).deleteApiKey(upgraded);
        Mockito.verify(accountService, Mockito.never()).deleteApiKey(restricted);
        // only those names are looked at: a cks-<uuid> pair, or one an operator added, is left
        Mockito.verify(apiKeyPairDao, Mockito.times(2)).listByUserIdAndName(Mockito.eq(SERVICE_USER_ID), Mockito.anyString());
    }

    @Test
    public void testRetireSharedKeyPairsAfterLastClusterIsDestroyedDeletesTheKeyPairNamedAfterTheUser() {
        Account owner = mockActiveOwner(Account.Type.PROJECT);
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(List.of());
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        ApiKeyPairVO shared = mockServiceUserKeyPair(1L, String.valueOf(SERVICE_USER_ID), false);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService).deleteApiKey(shared);
    }

    @Test
    public void testRetireSharedKeyPairsGoesOnWhenADeleteFails() {
        Account owner = mockActiveOwner(Account.Type.PROJECT);
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(List.of());
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        ApiKeyPairVO upgraded = mockServiceUserKeyPair(1L, "Active key pair", false);
        ApiKeyPairVO older = mockServiceUserKeyPair(2L, String.valueOf(SERVICE_USER_ID), false);
        Mockito.doThrow(new CloudRuntimeException("failed")).when(accountService).deleteApiKey(upgraded);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService).deleteApiKey(older);
    }

    @Test
    public void testRetireSharedKeyPairsWithoutServiceUserDeletesNothing() {
        Account owner = mockActiveOwner(Account.Type.PROJECT);
        Mockito.doReturn(null).when(kubernetesClusterManager).findServiceUserId(owner);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(apiKeyPairDao, Mockito.never()).listByUserIdAndName(Mockito.anyLong(), Mockito.anyString());
        Mockito.verify(kubernetesClusterDao, Mockito.never()).listAll();
    }

    @Test
    public void testRetireSharedKeyPairsOfAnAccountKeepsItWhileAProjectClusterIsNotMigrated() {
        Account owner = mockActiveOwner(Account.Type.NORMAL);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        mockServiceUserKeyPair(1L, "Active key pair", false);
        mockAccountOfType(20L, Account.Type.PROJECT);
        List<KubernetesClusterVO> clusters = List.of(mockAccountCluster(CLUSTER_ID, true), mockCluster(11L, 20L, false));
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        // before 4.19.3 a project cluster got the service user of the account that created it
        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRetireSharedKeyPairsOfAnAccountIgnoresTheClustersOfOtherAccounts() {
        Account owner = mockActiveOwner(Account.Type.NORMAL);
        mockAccountOfType(30L, Account.Type.NORMAL);
        KubernetesClusterVO external = mockCluster(12L, ACCOUNT_ID, false);
        Mockito.when(external.getClusterType()).thenReturn(KubernetesCluster.ClusterType.ExternalManaged);
        List<KubernetesClusterVO> clusters = List.of(mockAccountCluster(CLUSTER_ID, true), mockCluster(11L, 30L, false), external);
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        ApiKeyPairVO shared = mockServiceUserKeyPair(1L, "Active key pair", false);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService).deleteApiKey(shared);
    }

    @Test
    public void testRetireSharedKeyPairsOfAProjectIgnoresOtherProjectsClusters() {
        Account owner = mockActiveOwner(Account.Type.PROJECT);
        List<KubernetesClusterVO> clusters = List.of(mockAccountCluster(CLUSTER_ID, true), mockCluster(11L, 20L, false));
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        ApiKeyPairVO shared = mockServiceUserKeyPair(1L, "Active key pair", false);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService).deleteApiKey(shared);
        Mockito.verify(accountDao, Mockito.never()).findByIdIncludingRemoved(Mockito.anyLong());
    }

    @Test
    public void testRetireSharedKeyPairsOfARemovedAccountDeletesNothing() {
        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(kubernetesClusterManager, Mockito.never()).findServiceUserId(Mockito.any());
        Mockito.verify(apiKeyPairDao, Mockito.never()).listByUserIdAndName(Mockito.anyLong(), Mockito.anyString());
        Mockito.verify(kubernetesClusterDao, Mockito.never()).listAll();
        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRetireSharedKeyPairsOfAnAccountKeepsItWhileAClusterOfARemovedAccountIsNotMigrated() {
        Account owner = mockActiveOwner(Account.Type.NORMAL);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        mockServiceUserKeyPair(1L, "Active key pair", false);
        AccountVO removed = Mockito.mock(AccountVO.class);
        Mockito.when(removed.getRemoved()).thenReturn(new Date());
        Mockito.when(accountDao.findByIdIncludingRemoved(30L)).thenReturn(removed);
        List<KubernetesClusterVO> clusters = List.of(mockAccountCluster(CLUSTER_ID, true), mockCluster(11L, 30L, false));
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        // older versions gave the clusters of a removed account the service user of the caller
        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRetireSharedKeyPairsWithoutASharedKeyPairDoesNotLookAtTheClusters() {
        Account owner = mockActiveOwner(Account.Type.NORMAL);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(kubernetesClusterDao, Mockito.never()).listAll();
    }

    @Test
    public void testRetireSharedKeyPairsOnlyLogsAFailure() {
        Mockito.doThrow(new NullPointerException()).when(kubernetesClusterManager).listUnusedSharedKeyPairs(ACCOUNT_ID);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRotateReadsWhatTheClusterHeldBeforeItCreatesTheNewKeyPair() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);
        Mockito.doReturn(LEGACY_HASH).when(kubernetesClusterManager).readCloudStackSecretApiKeyHash(kubernetesCluster);
        ApiKeyPair newKeyPair = mockKeyPair(6L);
        Mockito.doReturn(newKeyPair).when(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);
        Mockito.doReturn(null).when(kubernetesClusterManager).updateCloudStackSecret(kubernetesCluster, newKeyPair);

        Assert.assertThrows(CloudRuntimeException.class, () -> rotate(cmd));

        // recorded even though the rotation failed: the secret may hold the new key pair now
        InOrder order = Mockito.inOrder(kubernetesClusterDetailsDao, kubernetesClusterManager);
        order.verify(kubernetesClusterDetailsDao).addDetail(CLUSTER_ID, KubernetesClusterManagerImpl.LEGACY_API_KEY_HASH_DETAIL, LEGACY_HASH, false);
        order.verify(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);
    }

    @Test
    public void testRotateGoesOnWhenWhatTheClusterHeldCannotBeRead() {
        RotateKubernetesClusterKeysCmd cmd = mockRotateCmd(KubernetesCluster.State.Running);
        Mockito.doReturn(null).when(kubernetesClusterManager).readCloudStackSecretApiKeyHash(kubernetesCluster);
        ApiKeyPair newKeyPair = mockKeyPair(6L);
        Mockito.doReturn(newKeyPair).when(kubernetesClusterManager).createKubernetesClusterKeyPair(kubernetesCluster);
        Mockito.doReturn(RESTARTED).when(kubernetesClusterManager).updateCloudStackSecret(kubernetesCluster, newKeyPair);
        Mockito.doNothing().when(kubernetesClusterManager).deleteKubernetesClusterKeyPairs(kubernetesCluster, newKeyPair);
        Mockito.when(kubernetesCluster.getAccountId()).thenReturn(ACCOUNT_ID);
        Mockito.doNothing().when(kubernetesClusterManager).markMigrationApplied(CLUSTER_ID, OwnApiKeyPairMigration.ID);
        Mockito.doNothing().when(kubernetesClusterManager).retireSharedKeyPairs(ACCOUNT_ID, null);

        // the secret is rewritten all the same; only the account's own shared key pair is looked at
        rotate(cmd);

        Mockito.verify(kubernetesClusterManager).retireSharedKeyPairs(ACCOUNT_ID, null);
        Mockito.verify(kubernetesClusterDetailsDao, Mockito.never()).addDetail(CLUSTER_ID, KubernetesClusterManagerImpl.LEGACY_API_KEY_HASH_DETAIL, null, false);
    }

    @Test
    public void testGetLegacyApiKeyHashReturnsTheRecordedOneWithoutReading() {
        Mockito.when(kubernetesClusterDetailsDao.findDetail(CLUSTER_ID, KubernetesClusterManagerImpl.LEGACY_API_KEY_HASH_DETAIL))
                .thenReturn(new KubernetesClusterDetailsVO(CLUSTER_ID, KubernetesClusterManagerImpl.LEGACY_API_KEY_HASH_DETAIL, LEGACY_HASH, false));

        Assert.assertEquals(LEGACY_HASH, kubernetesClusterManager.getLegacyApiKeyHash(kubernetesCluster, true));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
    }

    @Test
    public void testGetLegacyApiKeyHashDoesNotReadAClusterThatHasHadAKeyPairOfItsOwn() {
        mockCurrentKeyPair(5L);

        withLocks(() -> Assert.assertNull(kubernetesClusterManager.getLegacyApiKeyHash(kubernetesCluster, true)));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
    }

    @Test
    public void testGetLegacyApiKeyHashDoesNotReadAClusterARotationMadeAKeyPairFor() {
        Mockito.when(kubernetesCluster.getUuid()).thenReturn("cluster-uuid");
        Mockito.when(apiKeyPairDao.listByName("cks-cluster-uuid")).thenReturn(List.of(Mockito.mock(ApiKeyPairVO.class)));

        // a rotation that failed after storing the new key pair recorded nothing
        withLocks(() -> Assert.assertNull(kubernetesClusterManager.getLegacyApiKeyHash(kubernetesCluster, true)));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
    }

    @Test
    public void testGetLegacyApiKeyHashDoesNotReadWhileTheClusterIsBeingRotated() {
        GlobalLock lock = Mockito.mock(GlobalLock.class);
        Mockito.when(lock.lock(KubernetesClusterManagerImpl.KEY_ROTATION_LOCK_TIMEOUT)).thenReturn(false);
        try (MockedStatic<GlobalLock> lockMock = Mockito.mockStatic(GlobalLock.class)) {
            lockMock.when(() -> GlobalLock.getInternLock(KubernetesClusterManagerImpl.KEY_ROTATION_LOCK + CLUSTER_ID)).thenReturn(lock);
            Assert.assertNull(kubernetesClusterManager.getLegacyApiKeyHash(kubernetesCluster, true));
        }

        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
        Mockito.verify(lock, Mockito.never()).unlock();
        Mockito.verify(lock).releaseRef();
    }

    @Test
    public void testGetLegacyApiKeyHashWithoutReadDoesNotRead() {
        Assert.assertNull(kubernetesClusterManager.getLegacyApiKeyHash(kubernetesCluster, false));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
    }

    @Test
    public void testGetLegacyApiKeyHashRecordsNothingWhenTheSecretCannotBeRead() {
        Mockito.doReturn(null).when(kubernetesClusterManager).readCloudStackSecretApiKeyHash(kubernetesCluster);

        withLocks(() -> Assert.assertNull(kubernetesClusterManager.getLegacyApiKeyHash(kubernetesCluster, true)));

        Mockito.verify(kubernetesClusterDetailsDao, Mockito.never()).addDetail(Mockito.anyLong(), Mockito.anyString(), Mockito.anyString(), Mockito.anyBoolean());
    }

    /** Runs with every rotation lock free */
    private void withLocks(Runnable runnable) {
        GlobalLock lock = Mockito.mock(GlobalLock.class);
        Mockito.lenient().when(lock.lock(KubernetesClusterManagerImpl.KEY_ROTATION_LOCK_TIMEOUT)).thenReturn(true);
        try (MockedStatic<GlobalLock> lockMock = Mockito.mockStatic(GlobalLock.class)) {
            lockMock.when(() -> GlobalLock.getInternLock(Mockito.anyString())).thenReturn(lock);
            runnable.run();
        }
    }

    private void mockRecordedLegacyApiKeyHash(long clusterId, String hash) {
        Mockito.when(kubernetesClusterDetailsDao.findDetail(clusterId, KubernetesClusterManagerImpl.LEGACY_API_KEY_HASH_DETAIL))
                .thenReturn(new KubernetesClusterDetailsVO(clusterId, KubernetesClusterManagerImpl.LEGACY_API_KEY_HASH_DETAIL, hash, false));
    }

    private ApiKeyPairVO mockAccountSharedKeyPairWithAProjectCluster(long projectClusterId, KubernetesCluster.State state) {
        Account owner = mockActiveOwner(Account.Type.NORMAL);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        ApiKeyPairVO shared = mockServiceUserKeyPair(1L, "Active key pair", false);
        mockAccountOfType(20L, Account.Type.PROJECT);
        KubernetesClusterVO projectCluster = mockCluster(projectClusterId, 20L, false);
        Mockito.lenient().when(projectCluster.getState()).thenReturn(state);
        List<KubernetesClusterVO> clusters = List.of(mockAccountCluster(CLUSTER_ID, true), projectCluster);
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);
        return shared;
    }

    @Test
    public void testRetireSharedKeyPairsOfAnAccountDeletesItWhenTheProjectClusterHoldsAnotherKey() {
        ApiKeyPairVO shared = mockAccountSharedKeyPairWithAProjectCluster(11L, KubernetesCluster.State.Stopped);
        mockRecordedLegacyApiKeyHash(11L, DigestUtils.sha256Hex("project-key"));

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService).deleteApiKey(shared);
        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
    }

    @Test
    public void testRetireSharedKeyPairsOfAnAccountKeepsItWhileTheProjectClusterHoldsIt() {
        mockAccountSharedKeyPairWithAProjectCluster(11L, KubernetesCluster.State.Running);
        mockRecordedLegacyApiKeyHash(11L, LEGACY_HASH);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRetireSharedKeyPairsChecksTheRecordedHashesBeforeReadingAnyCluster() {
        Account owner = mockActiveOwner(Account.Type.NORMAL);
        Mockito.doReturn(SERVICE_USER_ID).when(kubernetesClusterManager).findServiceUserId(owner);
        mockServiceUserKeyPair(1L, "Active key pair", false);
        mockAccountOfType(20L, Account.Type.PROJECT);
        KubernetesClusterVO unread = mockCluster(11L, 20L, false);
        Mockito.lenient().when(unread.getState()).thenReturn(KubernetesCluster.State.Running);
        List<KubernetesClusterVO> clusters = List.of(unread, mockCluster(12L, 20L, false));
        Mockito.when(kubernetesClusterDao.listAll()).thenReturn(clusters);
        mockRecordedLegacyApiKeyHash(12L, LEGACY_HASH);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
    }

    @Test
    public void testRetireSharedKeyPairsReadsARunningClusterNotRecordedAndRecordsIt() {
        ApiKeyPairVO shared = mockAccountSharedKeyPairWithAProjectCluster(11L, KubernetesCluster.State.Running);
        String projectKeyHash = DigestUtils.sha256Hex("project-key");
        Mockito.doReturn(projectKeyHash).when(kubernetesClusterManager).readCloudStackSecretApiKeyHash(Mockito.argThat(cluster -> cluster.getId() == 11L));

        withLocks(() -> kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null));

        Mockito.verify(kubernetesClusterDetailsDao).addDetail(11L, KubernetesClusterManagerImpl.LEGACY_API_KEY_HASH_DETAIL, projectKeyHash, false);
        Mockito.verify(accountService).deleteApiKey(shared);
    }

    @Test
    public void testRetireSharedKeyPairsKeepsItWhileARunningClusterCannotBeRead() {
        mockAccountSharedKeyPairWithAProjectCluster(11L, KubernetesCluster.State.Running);
        Mockito.doReturn(null).when(kubernetesClusterManager).readCloudStackSecretApiKeyHash(Mockito.any());

        withLocks(() -> kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null));

        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
    }

    @Test
    public void testRetireSharedKeyPairsKeepsItWhileAClusterNotRecordedIsNotRunning() {
        mockAccountSharedKeyPairWithAProjectCluster(11L, KubernetesCluster.State.Stopped);

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, null);

        Mockito.verify(accountService, Mockito.never()).deleteApiKey(Mockito.any(ApiKeyPair.class));
        Mockito.verify(kubernetesClusterManager, Mockito.never()).readCloudStackSecretApiKeyHash(Mockito.any());
    }

    @Test
    public void testRetireSharedKeyPairsAlsoRetiresTheKeyPairOfTheAccountTheClusterHeld() {
        ApiKeyPairVO creators = Mockito.mock(ApiKeyPairVO.class);
        Mockito.when(creators.getApiKey()).thenReturn("api-1");
        Mockito.when(creators.getAccountId()).thenReturn(30L);
        ApiKeyPairVO other = Mockito.mock(ApiKeyPairVO.class);
        Mockito.when(other.getApiKey()).thenReturn("api-3");
        UserVO creator = Mockito.mock(UserVO.class);
        Mockito.when(creator.getId()).thenReturn(31L);
        Mockito.when(creator.getUsername()).thenReturn("creator-kubeadmin");
        UserVO otherUser = Mockito.mock(UserVO.class);
        Mockito.when(otherUser.getId()).thenReturn(41L);
        Mockito.when(otherUser.getUsername()).thenReturn("other-kubeadmin");
        // a person whose name has it in the middle is not a service user
        UserVO person = Mockito.mock(UserVO.class);
        Mockito.when(person.getUsername()).thenReturn("jo-kubeadmin-fan");
        Mockito.when(userDao.findUsersLike("-kubeadmin")).thenReturn(List.of(creator, otherUser, person));
        Mockito.when(apiKeyPairDao.listByUserIdAndName(Mockito.anyLong(), Mockito.anyString())).thenReturn(List.of());
        Mockito.when(apiKeyPairDao.listByUserIdAndName(31L, "31")).thenReturn(List.of(creators));
        Mockito.when(apiKeyPairDao.listByUserIdAndName(41L, "Active key pair")).thenReturn(List.of(other));
        Mockito.doReturn(List.of()).when(kubernetesClusterManager).listUnusedSharedKeyPairs(Mockito.anyLong());

        kubernetesClusterManager.retireSharedKeyPairs(ACCOUNT_ID, LEGACY_HASH);

        Mockito.verify(kubernetesClusterManager).listUnusedSharedKeyPairs(ACCOUNT_ID);
        Mockito.verify(kubernetesClusterManager).listUnusedSharedKeyPairs(30L);
        Mockito.verify(kubernetesClusterManager, Mockito.times(2)).listUnusedSharedKeyPairs(Mockito.anyLong());
    }

    private Account mockOwner(Account.Type type, String name) {
        Account owner = Mockito.mock(Account.class);
        Mockito.when(owner.getType()).thenReturn(type);
        Mockito.lenient().when(owner.getAccountName()).thenReturn(name);
        Mockito.lenient().when(owner.getId()).thenReturn(ACCOUNT_ID);
        Mockito.lenient().when(owner.getDomainId()).thenReturn(1L);
        Mockito.when(accountService.getActiveAccountById(ACCOUNT_ID)).thenReturn(owner);
        return owner;
    }

    private UserAccount mockUser(String username, long accountId) {
        UserAccount user = Mockito.mock(UserAccount.class);
        Mockito.lenient().when(user.getId()).thenReturn(SERVICE_USER_ID);
        Mockito.when(user.getAccountId()).thenReturn(accountId);
        Mockito.when(accountService.getActiveUserAccount(username, 1L)).thenReturn(user);
        return user;
    }

    @Test
    public void testFindServiceUserIdOfProjectDoesNotCreateItsServiceAccount() {
        Account project = mockOwner(Account.Type.PROJECT, "PrjAcct-p");
        Mockito.doReturn(null).when(kubernetesClusterManager).getProjectKubernetesAccount(project, false);

        Assert.assertNull(kubernetesClusterManager.findServiceUserId(accountService.getActiveAccountById(ACCOUNT_ID)));

        Mockito.verify(kubernetesClusterManager, Mockito.never()).getProjectKubernetesAccount(project, true);
    }

    @Test
    public void testFindServiceUserIdOfProjectIsTheUserOfItsServiceAccount() {
        Account project = mockOwner(Account.Type.PROJECT, "PrjAcct-p");
        Mockito.when(serviceAccount.getAccountName()).thenReturn("kubeadmin-284e482c");
        Mockito.when(serviceAccount.getId()).thenReturn(SERVICE_ACCOUNT_ID);
        Mockito.when(serviceAccount.getDomainId()).thenReturn(1L);
        Mockito.doReturn(serviceAccount).when(kubernetesClusterManager).getProjectKubernetesAccount(project, false);
        mockUser("kubeadmin-284e482c", SERVICE_ACCOUNT_ID);

        Assert.assertEquals(Long.valueOf(SERVICE_USER_ID), kubernetesClusterManager.findServiceUserId(accountService.getActiveAccountById(ACCOUNT_ID)));
    }

    @Test
    public void testFindServiceUserIdFindsTheKubeadminUserOfTheAccount() {
        mockOwner(Account.Type.NORMAL, "dev");
        mockUser("dev-kubeadmin", ACCOUNT_ID);

        Assert.assertEquals(Long.valueOf(SERVICE_USER_ID), kubernetesClusterManager.findServiceUserId(accountService.getActiveAccountById(ACCOUNT_ID)));
    }

    @Test
    public void testFindServiceUserIdIgnoresAUserOfThatNameInAnotherAccount() {
        mockOwner(Account.Type.NORMAL, "dev");
        mockUser("dev-kubeadmin", 99L);

        Assert.assertNull(kubernetesClusterManager.findServiceUserId(accountService.getActiveAccountById(ACCOUNT_ID)));
    }

    @Test
    public void testFindServiceUserIdOfAnAccountNamedLikeAProjectServiceAccountIsNotItsOwnUser() {
        mockOwner(Account.Type.NORMAL, "kubeadmin-ops");

        Assert.assertNull(kubernetesClusterManager.findServiceUserId(accountService.getActiveAccountById(ACCOUNT_ID)));

        Mockito.verify(accountService).getActiveUserAccount("kubeadmin-ops-kubeadmin", 1L);
    }

}
