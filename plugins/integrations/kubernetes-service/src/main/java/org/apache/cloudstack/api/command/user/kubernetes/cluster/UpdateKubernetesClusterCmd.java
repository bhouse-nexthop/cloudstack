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
package org.apache.cloudstack.api.command.user.kubernetes.cluster;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.inject.Inject;

import org.apache.cloudstack.acl.RoleType;
import org.apache.cloudstack.acl.SecurityChecker;
import org.apache.cloudstack.api.ACL;
import org.apache.cloudstack.api.APICommand;
import org.apache.cloudstack.api.ApiCommandResourceType;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.ApiErrorCode;
import org.apache.cloudstack.api.BaseAsyncCmd;
import org.apache.cloudstack.api.Parameter;
import org.apache.cloudstack.api.ResponseObject;
import org.apache.cloudstack.api.ServerApiException;
import org.apache.cloudstack.api.response.KubernetesClusterResponse;
import org.apache.cloudstack.context.CallContext;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.math.NumberUtils;

import com.cloud.exception.InvalidParameterValueException;
import com.cloud.kubernetes.cluster.KubernetesCluster;
import com.cloud.kubernetes.cluster.KubernetesClusterEventTypes;
import com.cloud.kubernetes.cluster.KubernetesClusterService;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper;
import com.cloud.kubernetes.cluster.utils.KubeadmConfigBuilder;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.vm.VmDetailConstants;

@APICommand(name = "updateKubernetesCluster",
        description = "Updates the template, service offering, root disk size and affinity groups of the node types of a CloudManaged Kubernetes cluster. " +
                "The new settings are used for the nodes created from then on. With rollout=true, the existing nodes that differ from them are " +
                "drained, stopped, changed and started again, one at a time, or maxunavailable worker nodes at a time. A worker node with " +
                "another template is recreated from the new one, keeping its name and addresses. A control or etcd node with another template, " +
                "and with surge=true a worker node too, is replaced: a new node is created with the settings of its type, joins the cluster, " +
                "and the old one is drained and removed. A rollout that fails is resumed by calling this API again with rollout=true. " +
                "The kube-apiserver, etcd, kube-controller-manager and kube-scheduler arguments and the kubelet configuration are stored too, and a " +
                "rollout applies them without restarting the nodes: the kubeadm configuration of the cluster first, then the etcd nodes, the control " +
                "nodes and the worker nodes one at a time, each component restarted with them and healthy again before the next",
        responseObject = KubernetesClusterResponse.class,
        responseView = ResponseObject.ResponseView.Restricted,
        entityType = {KubernetesCluster.class},
        requestHasSensitiveInfo = false,
        responseHasSensitiveInfo = true,
        since = "24.0.0",
        authorized = {RoleType.Admin, RoleType.ResourceAdmin, RoleType.DomainAdmin, RoleType.User})
public class UpdateKubernetesClusterCmd extends BaseAsyncCmd {

    @Inject
    public KubernetesClusterService kubernetesClusterService;
    @Inject
    protected KubernetesServiceHelper kubernetesServiceHelper;

    /////////////////////////////////////////////////////
    //////////////// API parameters /////////////////////
    /////////////////////////////////////////////////////
    @Parameter(name = ApiConstants.ID, type = CommandType.UUID, required = true,
            entityType = KubernetesClusterResponse.class,
            description = "The ID of the Kubernetes cluster")
    private Long id;

    @ACL(accessType = SecurityChecker.AccessType.UseEntry)
    @Parameter(name = ApiConstants.NODE_TYPE_OFFERING_MAP, type = CommandType.MAP,
            description = "Node type to service offering ID mapping, for the node types control, worker and etcd. " +
                    "Example: nodeofferings[0].node=worker&nodeofferings[0].offering=<offering ID>")
    private Map<String, Map<String, String>> serviceOfferingNodeTypeMap;

    @ACL(accessType = SecurityChecker.AccessType.UseEntry)
    @Parameter(name = ApiConstants.NODE_TYPE_TEMPLATE_MAP, type = CommandType.MAP,
            description = "Node type to template ID mapping, for the node types control, worker and etcd. " +
                    "A rollout recreates the worker nodes from it, which replaces their root disks: what is on them, such as hostPath " +
                    "or local path volumes, is lost. Control and etcd nodes are replaced by new nodes, one at a time. " +
                    "Example: nodetemplates[0].node=worker&nodetemplates[0].template=<template ID>")
    private Map<String, Map<String, String>> templateNodeTypeMap;

    @Parameter(name = ApiConstants.NODE_TYPE_ROOT_DISK_SIZE_MAP, type = CommandType.MAP,
            description = "Node type to root disk size in GB mapping, for the node types control, worker and etcd. " +
                    "Example: noderootdisksizes[0].node=worker&noderootdisksizes[0].size=50. A rollout only grows root disks, " +
                    "but with surge=true it replaces the nodes whose root disk is larger")
    private Map<String, Map<String, String>> rootDiskSizeNodeTypeMap;

    @ACL(accessType = SecurityChecker.AccessType.UseEntry)
    @Parameter(name = ApiConstants.NODE_TYPE_AFFINITY_GROUP_MAP, type = CommandType.MAP,
            description = "Node type to affinity group IDs mapping, for the node types control, worker and etcd. " +
                    "The groups replace those of the node type. " +
                    "Example: nodeaffinitygroups[0].node=worker&nodeaffinitygroups[0].affinitygroup=<group ID>,<group ID>")
    private Map<String, Map<String, String>> affinityGroupNodeTypeMap;

    @Parameter(name = ApiConstants.ROLLOUT, type = CommandType.BOOLEAN,
            description = "Whether to restart the existing nodes that differ from the settings of their node type with them. " +
                    "The cluster must be Running or Alert. If false, the default, only the settings are stored")
    private Boolean rollout;

    @Parameter(name = ApiConstants.CANCEL_ROLLOUT, type = CommandType.BOOLEAN,
            description = "Asks the rollout, or the upgrade of upgradeKubernetesCluster, in progress to stop once it is done with the nodes it is working on. Takes no other parameter")
    private Boolean cancelRollout;

    @Parameter(name = ApiConstants.MAX_UNAVAILABLE, type = CommandType.INTEGER,
            description = "With rollout=true, the number of worker nodes restarted at a time, 1 by default; " +
                    "above 1, it must be less than the number of worker nodes. " +
                    "A cluster with a single worker node has no worker left running while it restarts. " +
                    "Control and etcd nodes are always restarted one at a time, and only if the others keep the cluster running")
    private Integer maxUnavailable;

    @Parameter(name = ApiConstants.SURGE, type = CommandType.BOOLEAN,
            description = "With rollout=true, whether to replace the worker nodes with another template by new nodes rather than recreating them, " +
                    "and the nodes whose root disk is larger than the root disk size of their type. A new node is created and joins the cluster " +
                    "before the one it replaces is drained and removed, one node at a time, so there must be room for one more node of the type. " +
                    "A new node does not get the labels or taints set by hand on the node it replaces. " +
                    "False by default; control and etcd nodes with another template are always replaced")
    private Boolean surge;

    @Parameter(name = ApiConstants.API_SERVER_ARGS, type = CommandType.MAP,
            description = "kube-apiserver arguments, without the leading dashes. They replace those set before. " +
                    "Example: apiserverargs[0].key=oidc-issuer-url&apiserverargs[0].value=https://idp.example.com",
            since = "24.0.0")
    private Map apiServerArgs;

    @Parameter(name = ApiConstants.ETCD_ARGS, type = CommandType.MAP,
            description = "etcd arguments, without the leading dashes, for the stacked etcd members on the control nodes or for the etcd nodes. " +
                    "They replace those set before. Example: etcdargs[0].key=heartbeat-interval&etcdargs[0].value=500",
            since = "24.0.0")
    private Map etcdArgs;

    @Parameter(name = ApiConstants.CONTROLLER_MANAGER_ARGS, type = CommandType.MAP,
            description = "kube-controller-manager arguments, without the leading dashes. They replace those set before. " +
                    "Example: controllermanagerargs[0].key=leader-elect-lease-duration&controllermanagerargs[0].value=60s",
            since = "24.0.0")
    private Map controllerManagerArgs;

    @Parameter(name = ApiConstants.SCHEDULER_ARGS, type = CommandType.MAP,
            description = "kube-scheduler arguments, without the leading dashes. They replace those set before. " +
                    "Example: schedulerargs[0].key=leader-elect-lease-duration&schedulerargs[0].value=60s",
            since = "24.0.0")
    private Map schedulerArgs;

    @Parameter(name = ApiConstants.KUBELET_CONFIG, type = CommandType.STRING, length = KubeadmConfigBuilder.MAX_KUBELET_CONFIG_LENGTH,
            description = "KubeletConfiguration fields as a JSON object, for every node of the cluster. They replace those set before. " +
                    "Example: {\"systemReserved\":{\"cpu\":\"500m\",\"memory\":\"1Gi\"}}",
            since = "24.0.0")
    private String kubeletConfig;

    @Parameter(name = ApiConstants.RESET_NODE_SETTINGS, type = CommandType.LIST, collectionType = CommandType.STRING,
            description = "The settings to remove, which brings back the defaults of kubeadm on the nodes: any of apiserverargs, etcdargs, " +
                    "controllermanagerargs, schedulerargs and kubeletconfig",
            since = "24.0.0")
    private List<String> resetNodeSettings;

    /////////////////////////////////////////////////////
    /////////////////// Accessors ///////////////////////
    /////////////////////////////////////////////////////

    public Long getId() {
        return id;
    }

    public Map<String, Long> getServiceOfferingNodeTypeMap() {
        return kubernetesServiceHelper.getServiceOfferingNodeTypeMap(serviceOfferingNodeTypeMap);
    }

    public Map<String, Long> getTemplateNodeTypeMap() {
        return kubernetesServiceHelper.getTemplateNodeTypeMap(templateNodeTypeMap);
    }

    /** The root disk sizes in GB, by node type */
    public Map<String, Long> getRootDiskSizeNodeTypeMap() {
        Map<String, Long> mapping = new HashMap<>();
        if (MapUtils.isEmpty(rootDiskSizeNodeTypeMap)) {
            return mapping;
        }
        for (Map<String, String> entry : rootDiskSizeNodeTypeMap.values()) {
            String nodeType = entry.get(VmDetailConstants.CKS_NODE_TYPE);
            String size = entry.get(ApiConstants.SIZE);
            if (StringUtils.isAnyEmpty(nodeType, size)) {
                throw new InvalidParameterValueException(String.format("Incomplete node type to root disk size mapping: '%s' -> '%s'", nodeType, size));
            }
            if (!kubernetesServiceHelper.isValidNodeType(nodeType)) {
                throw new InvalidParameterValueException(String.format("The provided value '%s' for node type is invalid", nodeType));
            }
            long sizeGb = NumberUtils.toLong(size, -1);
            if (sizeGb < 0) {
                throw new InvalidParameterValueException(String.format("The root disk size '%s' for node type %s is not a number of GB", size, nodeType));
            }
            mapping.put(nodeType.toUpperCase(), sizeGb);
        }
        return mapping;
    }

    public Map<String, List<Long>> getAffinityGroupNodeTypeMap() {
        return kubernetesServiceHelper.getAffinityGroupNodeTypeMap(affinityGroupNodeTypeMap);
    }

    /** The arguments given for each component, leaving out the components without any */
    public Map<KubeadmConfigBuilder.Component, Map<String, String>> getComponentArgs() {
        return KubeadmConfigBuilder.componentArgsFromParameters(apiServerArgs, etcdArgs, controllerManagerArgs, schedulerArgs);
    }

    public String getKubeletConfig() {
        return kubeletConfig;
    }

    public List<String> getResetNodeSettings() {
        return resetNodeSettings == null ? List.of() : resetNodeSettings;
    }

    public boolean isRollout() {
        return Boolean.TRUE.equals(rollout);
    }

    public boolean isCancelRollout() {
        return Boolean.TRUE.equals(cancelRollout);
    }

    public Integer getMaxUnavailable() {
        return maxUnavailable;
    }

    public boolean isSurge() {
        return Boolean.TRUE.equals(surge);
    }

    @Override
    public String getEventType() {
        return KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_UPDATE;
    }

    @Override
    public String getEventDescription() {
        KubernetesCluster cluster = _entityMgr.findById(KubernetesCluster.class, getId());
        return String.format("Updating Kubernetes cluster ID: %s", cluster != null ? cluster.getUuid() : getId());
    }

    @Override
    public long getEntityOwnerId() {
        return CallContext.current().getCallingAccount().getId();
    }

    @Override
    public ApiCommandResourceType getApiResourceType() {
        return ApiCommandResourceType.KubernetesCluster;
    }

    @Override
    public Long getApiResourceId() {
        return getId();
    }

    /////////////////////////////////////////////////////
    /////////////// API Implementation///////////////////
    /////////////////////////////////////////////////////

    @Override
    public void execute() throws ServerApiException {
        try {
            kubernetesClusterService.updateKubernetesCluster(this);
            final KubernetesClusterResponse response = kubernetesClusterService.createKubernetesClusterResponse(getId());
            response.setResponseName(getCommandName());
            setResponseObject(response);
        } catch (CloudRuntimeException ex) {
            throw new ServerApiException(ApiErrorCode.INTERNAL_ERROR, ex.getMessage());
        }
    }
}
