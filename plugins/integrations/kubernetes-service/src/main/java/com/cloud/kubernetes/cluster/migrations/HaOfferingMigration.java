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
package com.cloud.kubernetes.cluster.migrations;

import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.CONTROL;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.ETCD;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.WORKER;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import javax.inject.Inject;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterManagerImpl;
import com.cloud.kubernetes.cluster.KubernetesClusterVmMapVO;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterRollingUpdateWorker;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterUtil;
import com.cloud.service.ServiceOfferingVO;
import com.cloud.service.dao.ServiceOfferingDao;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.vm.UserVmVO;
import com.cloud.vm.dao.UserVmDao;

/**
 * Turns on HA for the node VMs, so that CloudStack starts again a node whose VM stopped without it being asked to.
 * A VM takes HA from its service offering when it is deployed or given another offering, and a service offering can
 * not be changed to offer HA through the API, so node types on one that does not are given one that does by
 * updateKubernetesCluster, whose rollout turns HA on as it changes the offering of each node. Nodes on an offering that
 * offers HA but with HA off, turned off for the VM or the offering changed in the database, get it here, while they
 * run. The offering of each node type is checked too, as a rollout or scale would otherwise put nodes back on an
 * offering without HA.
 */
public class HaOfferingMigration extends KubernetesClusterMigration {

    public static final String ID = "ha-offering";

    protected Logger logger = LogManager.getLogger(getClass());

    @Inject
    protected UserVmDao userVmDao;
    @Inject
    protected ServiceOfferingDao serviceOfferingDao;

    public HaOfferingMigration(KubernetesClusterManagerImpl manager) {
        super(manager);
    }

    @Override
    public String getId() {
        return ID;
    }

    @Override
    public String getDescription() {
        return "Turns on HA for the node VMs, so that CloudStack starts a node again when its VM stops unexpectedly, also where it was turned off for a VM. " +
                "Node types on a service offering that does not offer HA are first given one that does with updateKubernetesCluster rollout=true";
    }

    @Override
    public Scope getScope() {
        return Scope.CLUSTER;
    }

    /** The VM of the node, unless it is an external node or has HA */
    protected UserVmVO getVmWithoutHa(KubernetesClusterVmMapVO vmMap) {
        UserVmVO vm = vmMap.isExternalNode() ? null : userVmDao.findById(vmMap.getVmId());
        return vm != null && !vm.isHaEnabled() ? vm : null;
    }

    /** The service offering if it does not offer HA, by name, or null if it does */
    protected String getOfferingWithoutHa(long offeringId) {
        ServiceOfferingVO offering = serviceOfferingDao.findByIdIncludingRemoved(offeringId);
        if (offering != null && offering.isOfferHA()) {
            return null;
        }
        return offering == null ? String.valueOf(offeringId) : offering.getName();
    }

    /**
     * The node types whose nodes are, or would be after a rollout or scale, on a service offering without HA, with that
     * offering: the offering of the type, and that of each node without HA
     */
    protected Map<KubernetesClusterNodeType, Set<String>> getNodeTypesWithoutHa(KubernetesCluster cluster) {
        Map<KubernetesClusterNodeType, Set<String>> types = new LinkedHashMap<>();
        boolean hasEtcdNodes = cluster.getEtcdNodeCount() != null && cluster.getEtcdNodeCount() > 0;
        for (KubernetesClusterNodeType type : hasEtcdNodes ? List.of(CONTROL, WORKER, ETCD) : List.of(CONTROL, WORKER)) {
            Long offeringId = manager.getNodeTypeServiceOfferingId(cluster, type);
            String offering = offeringId == null ? null : getOfferingWithoutHa(offeringId);
            if (offering != null) {
                types.computeIfAbsent(type, t -> new LinkedHashSet<>()).add(offering);
            }
        }
        for (KubernetesClusterVmMapVO vmMap : manager.kubernetesClusterVmMapDao.listByClusterId(cluster.getId())) {
            UserVmVO vm = getVmWithoutHa(vmMap);
            String offering = vm == null ? null : getOfferingWithoutHa(vm.getServiceOfferingId());
            if (offering != null) {
                types.computeIfAbsent(KubernetesClusterUtil.getNodeType(vmMap), t -> new LinkedHashSet<>()).add(offering);
            }
        }
        return types;
    }

    @Override
    public String checkPrecondition(KubernetesCluster cluster) {
        Map<KubernetesClusterNodeType, Set<String>> types = getNodeTypesWithoutHa(cluster);
        if (types.isEmpty()) {
            return null;
        }
        String names = types.entrySet().stream().map(entry -> String.format("%s nodes (%s)", entry.getKey().name().toLowerCase(), String.join(", ", entry.getValue())))
                .collect(Collectors.joining(", "));
        return String.format("a service offering that does not offer HA is that of the %s, or of some of them: give the node type one that does if it " +
                "has none, and move the nodes not on it yet onto it with updateKubernetesCluster rollout=true, which restarts each of them", names);
    }

    @Override
    public void applyToCluster(KubernetesClusterRollingUpdateWorker worker) {
        KubernetesCluster cluster = worker.getKubernetesCluster();
        // checked again, as the cluster may have changed since; nothing is changed unless every node can get HA
        String reason = checkPrecondition(cluster);
        if (reason != null) {
            throw new CloudRuntimeException(reason);
        }
        for (KubernetesClusterVmMapVO vmMap : manager.kubernetesClusterVmMapDao.listByClusterId(cluster.getId())) {
            UserVmVO vm = getVmWithoutHa(vmMap);
            if (vm == null) {
                continue;
            }
            UserVmVO update = userVmDao.createForUpdate();
            update.setHaEnabled(true);
            userVmDao.update(vm.getId(), update);
            logger.info("Turned on HA for node {} of Kubernetes cluster {}", vm.getHostName(), cluster);
        }
    }

    @Override
    public boolean verify(KubernetesCluster cluster, KubernetesClusterRollingUpdateWorker worker) {
        return getNodeTypesWithoutHa(cluster).isEmpty()
                && manager.kubernetesClusterVmMapDao.listByClusterId(cluster.getId()).stream().allMatch(vmMap -> getVmWithoutHa(vmMap) == null);
    }
}
