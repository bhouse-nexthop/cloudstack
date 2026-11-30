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
package com.cloud.kubernetes.cluster.utils;

import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.CONTROL;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.ETCD;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.WORKER;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.cloudstack.api.ApiConstants;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;

import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.utils.KubeadmConfigBuilder.Component;
import com.cloud.utils.exception.CloudRuntimeException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.reflect.TypeToken;

/**
 * The kube-apiserver, etcd, kube-controller-manager and kube-scheduler flags and the kubelet configuration fields of a
 * CKS cluster, as the cluster details hold them, and how they are brought to an existing cluster: what each node type
 * runs with, the kubeadm configuration that nodes joining later and Kubernetes upgrades take them from, and the flags
 * and fields CKS manages, which are the only ones it changes.
 * <p>
 * A flag or field CKS no longer sets goes back to the value kubeadm gives it, or is removed if kubeadm sets none.
 */
public final class KubernetesNodeSettings {

    /** Cluster detail: the names of the flags and kubelet fields, by parameter, that CKS may have set on the nodes */
    public static final String MANAGED_DETAIL = "nodesettings.managed";
    /** Cluster detail: the digest of the settings, by node type, that the kubeadm configuration of the cluster holds */
    public static final String APPLIED_DETAIL = "nodesettings.applied";
    /** VM detail: the digest of the settings the node runs with, if they were applied to it */
    public static final String NODE_DETAIL = "cks.nodesettings";
    /** The value of {@link #NODE_DETAIL} for a node that took part of the settings: it matches no digest */
    public static final String PARTIAL = "partial";
    /** The parameters, in the order the flags of their components are applied to a control node */
    public static final List<String> PARAMETERS = List.of(ApiConstants.ETCD_ARGS, ApiConstants.API_SERVER_ARGS,
            ApiConstants.CONTROLLER_MANAGER_ARGS, ApiConstants.SCHEDULER_ARGS, ApiConstants.KUBELET_CONFIG);
    public static final String KUBELET_CONFIG_PATH = "/var/lib/kubelet/config.yaml";
    /** kubelet fields whose state the kubelet keeps in a checkpoint, which refuses a new value until the node is drained and the state removed */
    public static final List<String> CHECKPOINTED_KUBELET_FIELDS = List.of("cpuManagerPolicy", "memoryManagerPolicy");
    /** what the state of a static CPU or memory manager depends on, so it can not change while one is set */
    public static final List<String> CHECKPOINTED_RESERVATION_FIELDS = List.of("kubeReserved", "systemReserved", "reservedSystemCPUs",
            "reservedMemory", "evictionHard");

    private static final Gson GSON = new Gson();
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final YAMLMapper YAML = YAMLMapper.builder()
            .disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER)
            .disable(YAMLGenerator.Feature.SPLIT_LINES)
            .build();

    private KubernetesNodeSettings() {
    }

    /** The component whose flags a parameter holds, or null for the kubelet configuration */
    public static Component getComponent(String parameter) {
        for (Component component : Component.values()) {
            if (component.getParameter().equals(parameter)) {
                return component;
            }
        }
        return null;
    }

    /** The parameters whose settings the nodes of a type run with */
    public static List<String> getParameters(KubernetesClusterNodeType type, boolean externalEtcd) {
        if (type == WORKER) {
            return List.of(ApiConstants.KUBELET_CONFIG);
        }
        if (type == ETCD) {
            return List.of(ApiConstants.ETCD_ARGS);
        }
        List<String> parameters = new ArrayList<>(PARAMETERS);
        if (externalEtcd) {
            parameters.remove(ApiConstants.ETCD_ARGS);
        }
        return parameters;
    }

    /** A digest of the settings the nodes of a type run with, which does not depend on the order of the flags or fields */
    public static String digest(Map<String, String> settings, KubernetesClusterNodeType type, boolean externalEtcd) {
        Map<String, String> canonical = new TreeMap<>();
        for (String parameter : getParameters(type, externalEtcd)) {
            String value = settings.get(parameter);
            if (StringUtils.isNotEmpty(value)) {
                canonical.put(parameter, getComponent(parameter) == null ? sorted(JsonParser.parseString(value)).toString()
                        : KubeadmConfigBuilder.argsToJson(KubeadmConfigBuilder.argsFromJson(value)));
            }
        }
        return DigestUtils.sha256Hex(GSON.toJson(canonical));
    }

    /** The digests of the settings of every node type of a cluster, by node type name */
    public static Map<String, String> digests(Map<String, String> settings, boolean externalEtcd) {
        Map<String, String> digests = new TreeMap<>();
        for (KubernetesClusterNodeType type : externalEtcd ? List.of(CONTROL, WORKER, ETCD) : List.of(CONTROL, WORKER)) {
            digests.put(type.name(), digest(settings, type, externalEtcd));
        }
        return digests;
    }

    public static String digestsToJson(Map<String, String> digests) {
        return GSON.toJson(new TreeMap<>(digests));
    }

    public static Map<String, String> digestsFromJson(String json) {
        return StringUtils.isEmpty(json) ? null : GSON.fromJson(json, new TypeToken<Map<String, String>>() { }.getType());
    }

    /** The names of the flags, as kubeadm gets them (see {@link KubeadmConfigBuilder#effectiveArgs}), and kubelet fields the settings set */
    public static Map<String, Set<String>> getNames(Map<String, String> settings, boolean auditPolicy) {
        Map<String, Set<String>> names = new TreeMap<>();
        for (String parameter : PARAMETERS) {
            Component component = getComponent(parameter);
            Set<String> parameterNames = new TreeSet<>();
            if (component != null) {
                parameterNames.addAll(getEffectiveArgs(settings, component, auditPolicy).keySet());
            } else if (StringUtils.isNotEmpty(settings.get(parameter))) {
                parameterNames.addAll(JsonParser.parseString(settings.get(parameter)).getAsJsonObject().keySet());
            }
            names.put(parameter, parameterNames);
        }
        return names;
    }

    public static Map<String, Set<String>> union(Map<String, Set<String>> a, Map<String, Set<String>> b) {
        Map<String, Set<String>> union = new TreeMap<>();
        for (Map<String, Set<String>> names : List.of(a, b)) {
            names.forEach((parameter, parameterNames) -> union.computeIfAbsent(parameter, p -> new TreeSet<>()).addAll(parameterNames));
        }
        return union;
    }

    public static String namesToJson(Map<String, Set<String>> names) {
        return GSON.toJson(names);
    }

    public static Map<String, Set<String>> namesFromJson(String json) {
        if (StringUtils.isEmpty(json)) {
            return null;
        }
        Map<String, Set<String>> names = GSON.fromJson(json, new TypeToken<Map<String, TreeSet<String>>>() { }.getType());
        return new TreeMap<>(names);
    }

    public static Map<String, String> getEffectiveArgs(Map<String, String> settings, Component component, boolean auditPolicy) {
        return KubeadmConfigBuilder.effectiveArgs(component, KubeadmConfigBuilder.argsFromJson(settings.get(component.getParameter())), auditPolicy);
    }

    /**
     * Sets the managed flags of the components in a kubeadm ClusterConfiguration to those of the settings: a flag the
     * settings set gets their value, another managed flag is removed, so that kubeadm gives it its own value or none.
     * Other flags and fields are kept. The etcd flags are left out with external etcd.
     *
     * @return the new ClusterConfiguration, or null if it does not change
     */
    public static String updateClusterConfiguration(String yaml, Map<String, String> settings, Map<String, Set<String>> managed, boolean auditPolicy) {
        ObjectNode root = readObject(yaml, "the kubeadm ClusterConfiguration");
        ObjectNode before = root.deepCopy();
        boolean list = StringUtils.endsWith(root.path("apiVersion").asText(), "/v1beta4");
        boolean externalEtcd = root.path("etcd").has("external");
        for (Component component : Component.values()) {
            if (component == Component.ETCD && externalEtcd) {
                continue;
            }
            Map<String, String> args = getEffectiveArgs(settings, component, auditPolicy);
            Set<String> names = new TreeSet<>(managed.getOrDefault(component.getParameter(), Set.of()));
            names.addAll(args.keySet());
            JsonNode existing = component == Component.ETCD ? root.path("etcd").path("local") : root.path(getSection(component));
            if (names.isEmpty() || args.isEmpty() && !existing.isObject()) {
                // nothing to set, and nothing to clear where there is no section
                continue;
            }
            ObjectNode section = component == Component.ETCD ? child(child(root, "etcd"), "local") : child(root, getSection(component));
            setExtraArgs(section, list, names, args);
        }
        return root.equals(before) ? null : write(root);
    }

    private static String getSection(Component component) {
        switch (component) {
            case API_SERVER:
                return "apiServer";
            case CONTROLLER_MANAGER:
                return "controllerManager";
            case SCHEDULER:
                return "scheduler";
            default:
                throw new IllegalArgumentException(component.name());
        }
    }

    private static void setExtraArgs(ObjectNode section, boolean list, Set<String> names, Map<String, String> args) {
        JsonNode current = section.get("extraArgs");
        if (list) {
            ArrayNode extraArgs = JSON.createArrayNode();
            if (current != null && current.isArray()) {
                current.forEach(arg -> {
                    if (!names.contains(arg.path("name").asText())) {
                        extraArgs.add(arg);
                    }
                });
            }
            args.forEach((name, value) -> extraArgs.addObject().put("name", name).put("value", value));
            setOrRemove(section, "extraArgs", extraArgs.isEmpty() ? null : extraArgs);
        } else {
            ObjectNode extraArgs = JSON.createObjectNode();
            if (current != null && current.isObject()) {
                current.fields().forEachRemaining(arg -> {
                    if (!names.contains(arg.getKey())) {
                        extraArgs.set(arg.getKey(), arg.getValue());
                    }
                });
            }
            args.forEach(extraArgs::put);
            setOrRemove(section, "extraArgs", extraArgs.isEmpty() ? null : extraArgs);
        }
    }

    /**
     * Sets the managed fields of a KubeletConfiguration, as the kubelet-config ConfigMap holds it, to those of the
     * kubelet configuration of the settings; another managed field gets the value kubeadm gives it by default, or is
     * removed if it gives none.
     *
     * @param defaults the KubeletConfiguration kubeadm gives by default
     * @return the new KubeletConfiguration, or null if it does not change
     */
    public static String updateKubeletConfiguration(String yaml, String kubeletConfig, Set<String> managed, ObjectNode defaults) {
        ObjectNode root = readObject(yaml, "the KubeletConfiguration of the cluster");
        ObjectNode before = root.deepCopy();
        ObjectNode wanted = StringUtils.isEmpty(kubeletConfig) ? JSON.createObjectNode() : readObject(kubeletConfig, "the kubelet configuration");
        Set<String> fields = new TreeSet<>(managed);
        wanted.fieldNames().forEachRemaining(fields::add);
        for (String field : fields) {
            setOrRemove(root, field, wanted.has(field) ? wanted.get(field) : defaults.get(field));
        }
        return root.equals(before) ? null : write(root);
    }

    /**
     * Sets the managed fields of the kubelet configuration file of a node to those of the KubeletConfiguration of the
     * cluster, keeping the other fields as they are
     *
     * @return the new file, or null if it does not change
     */
    public static String updateNodeKubeletConfiguration(String nodeYaml, String clusterYaml, Set<String> managed) {
        ObjectNode node = readObject(nodeYaml, "the kubelet configuration of the node");
        ObjectNode before = node.deepCopy();
        ObjectNode cluster = readObject(clusterYaml, "the KubeletConfiguration of the cluster");
        for (String field : managed) {
            setOrRemove(node, field, cluster.get(field));
        }
        return node.equals(before) ? null : write(node);
    }

    /** Whether a managed kubelet field is not in the kubelet configuration of the settings, so it needs the default of kubeadm */
    public static boolean needsKubeletDefaults(String kubeletConfig, Set<String> managed) {
        ObjectNode wanted = StringUtils.isEmpty(kubeletConfig) ? JSON.createObjectNode() : readObject(kubeletConfig, "the kubelet configuration");
        return managed.stream().anyMatch(field -> !wanted.has(field));
    }

    /** The KubeletConfiguration document of the output of kubeadm config print init-defaults --component-configs KubeletConfiguration */
    public static ObjectNode getKubeletDefaults(String printed) {
        try (MappingIterator<JsonNode> documents = YAML.readerFor(JsonNode.class).readValues(StringUtils.defaultString(printed))) {
            while (documents.hasNext()) {
                JsonNode document = documents.next();
                if (document != null && document.isObject() && "KubeletConfiguration".equals(document.path("kind").asText())) {
                    return (ObjectNode) document;
                }
            }
        } catch (IOException | RuntimeException e) {
            throw new CloudRuntimeException("Unable to read the default KubeletConfiguration of kubeadm: " + e.getMessage(), e);
        }
        throw new CloudRuntimeException("kubeadm printed no default KubeletConfiguration");
    }

    /**
     * The lines that tell the node script which flags of the static pods of a control node to set: "component flag"
     * for a managed flag the settings do not set, "component flag=value" for one they set
     */
    public static String getControlNodeSpec(Map<String, String> settings, Map<String, Set<String>> managed, boolean auditPolicy, boolean externalEtcd) {
        StringBuilder spec = new StringBuilder();
        for (String parameter : getParameters(CONTROL, externalEtcd)) {
            Component component = getComponent(parameter);
            if (component != null) {
                appendSpec(spec, component, getEffectiveArgs(settings, component, auditPolicy), managed.getOrDefault(parameter, Set.of()));
            }
        }
        return spec.toString();
    }

    /** The lines that tell the node script which etcd flags of an etcd node to set, as {@link #getControlNodeSpec} */
    public static String getEtcdNodeSpec(Map<String, String> settings, Map<String, Set<String>> managed) {
        StringBuilder spec = new StringBuilder();
        appendSpec(spec, Component.ETCD, getEffectiveArgs(settings, Component.ETCD, false), managed.getOrDefault(ApiConstants.ETCD_ARGS, Set.of()));
        return spec.toString();
    }

    private static void appendSpec(StringBuilder spec, Component component, Map<String, String> args, Set<String> managed) {
        Map<String, String> lines = new TreeMap<>();
        managed.forEach(name -> lines.put(name, null));
        lines.putAll(args);
        lines.forEach((name, value) -> spec.append(component.getProgram()).append(' ').append(name)
                .append(value == null ? "" : "=" + value).append('\n'));
    }

    private static ObjectNode child(ObjectNode parent, String name) {
        JsonNode node = parent.get(name);
        if (node != null && node.isObject()) {
            return (ObjectNode) node;
        }
        return parent.putObject(name);
    }

    private static void setOrRemove(ObjectNode node, String field, JsonNode value) {
        if (value == null || value.isNull()) {
            node.remove(field);
        } else {
            node.set(field, value);
        }
    }

    /** The first field of {@link #CHECKPOINTED_KUBELET_FIELDS} that differs between two kubelet configurations, or null */
    public static String getChangedCheckpointedField(String before, String after) {
        JsonNode old = StringUtils.isBlank(before) ? JSON.createObjectNode() : readObject(before, "the kubelet configuration");
        JsonNode updated = StringUtils.isBlank(after) ? JSON.createObjectNode() : readObject(after, "the kubelet configuration");
        String policy = CHECKPOINTED_KUBELET_FIELDS.stream().filter(field -> !getPolicy(old, field).equals(getPolicy(updated, field))).findFirst().orElse(null);
        if (policy != null || !hasStaticManager(old)) {
            return policy;
        }
        return CHECKPOINTED_RESERVATION_FIELDS.stream().filter(field -> !old.path(field).equals(updated.path(field))).findFirst().orElse(null);
    }

    /** A manager policy, with "none", the default, for an absent one */
    private static String getPolicy(JsonNode config, String field) {
        String value = config.path(field).asText("");
        return value.isEmpty() ? "none" : value.equalsIgnoreCase("none") ? "none" : value;
    }

    private static boolean hasStaticManager(JsonNode config) {
        return CHECKPOINTED_KUBELET_FIELDS.stream().anyMatch(field -> !"none".equals(getPolicy(config, field)));
    }

    private static ObjectNode readObject(String text, String what) {
        JsonNode node;
        try {
            node = YAML.readTree(StringUtils.defaultString(text));
        } catch (IOException e) {
            throw new CloudRuntimeException(String.format("Unable to read %s: %s", what, e.getMessage()), e);
        }
        if (node == null || !node.isObject()) {
            throw new CloudRuntimeException(String.format("Unable to read %s: it is not a YAML object", what));
        }
        return (ObjectNode) node;
    }

    private static String write(ObjectNode node) {
        try {
            return YAML.writeValueAsString(node);
        } catch (IOException e) {
            throw new CloudRuntimeException("Unable to write YAML: " + e.getMessage(), e);
        }
    }

    /** A JSON element with the fields of its objects in name order */
    private static JsonElement sorted(JsonElement element) {
        if (element.isJsonObject()) {
            JsonObject sorted = new JsonObject();
            Map<String, JsonElement> fields = new TreeMap<>();
            element.getAsJsonObject().entrySet().forEach(e -> fields.put(e.getKey(), e.getValue()));
            fields.forEach((name, value) -> sorted.add(name, sorted(value)));
            return sorted;
        }
        if (element.isJsonArray()) {
            JsonArray sorted = new JsonArray();
            element.getAsJsonArray().forEach(e -> sorted.add(sorted(e)));
            return sorted;
        }
        return element;
    }
}
