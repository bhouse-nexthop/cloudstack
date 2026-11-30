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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cloudstack.api.ApiConstants;
import org.junit.Assert;
import org.junit.Test;

import com.cloud.utils.exception.CloudRuntimeException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

public class KubernetesNodeSettingsTest {

    private static final YAMLMapper YAML = new YAMLMapper();

    /** A ClusterConfiguration as kubeadm 1.33 uploads it, with a flag set by hand that CKS does not manage */
    private static final String V1BETA4 = "apiServer:\n"
            + "  certSANs:\n"
            + "  - 10.1.1.10\n"
            + "  extraArgs:\n"
            + "  - name: profiling\n"
            + "    value: \"false\"\n"
            + "apiVersion: kubeadm.k8s.io/v1beta4\n"
            + "controlPlaneEndpoint: 10.1.1.10:6443\n"
            + "controllerManager: {}\n"
            + "etcd:\n"
            + "  local:\n"
            + "    dataDir: /var/lib/etcd\n"
            + "kind: ClusterConfiguration\n"
            + "kubernetesVersion: v1.33.1\n"
            + "networking:\n"
            + "  podSubnet: 10.244.0.0/16\n"
            + "scheduler: {}\n";

    private static final String V1BETA3 = "apiServer:\n"
            + "  extraArgs:\n"
            + "    authorization-mode: Node,RBAC\n"
            + "apiVersion: kubeadm.k8s.io/v1beta3\n"
            + "controllerManager:\n"
            + "  extraArgs:\n"
            + "    leader-elect-lease-duration: 30s\n"
            + "etcd:\n"
            + "  external:\n"
            + "    endpoints:\n"
            + "    - http://10.1.1.20:2379\n"
            + "kind: ClusterConfiguration\n"
            + "kubernetesVersion: v1.30.4\n";

    private static final String KUBELET = "apiVersion: kubelet.config.k8s.io/v1beta1\n"
            + "kind: KubeletConfiguration\n"
            + "cgroupDriver: systemd\n"
            + "clusterDNS:\n"
            + "- 10.96.0.10\n"
            + "shutdownGracePeriod: 0s\n"
            + "rotateCertificates: true\n";

    private static Map<String, String> settings(String... parameterValues) {
        Map<String, String> settings = new HashMap<>();
        for (int i = 0; i < parameterValues.length; i += 2) {
            settings.put(parameterValues[i], parameterValues[i + 1]);
        }
        return settings;
    }

    private static final Map<String, String> RIDE_THROUGH = settings(
            ApiConstants.ETCD_ARGS, "{\"election-timeout\":\"5000\",\"heartbeat-interval\":\"500\"}",
            ApiConstants.CONTROLLER_MANAGER_ARGS, "{\"leader-elect-lease-duration\":\"60s\",\"leader-elect-renew-deadline\":\"40s\",\"leader-elect-retry-period\":\"5s\"}",
            ApiConstants.SCHEDULER_ARGS, "{\"leader-elect-lease-duration\":\"60s\",\"leader-elect-renew-deadline\":\"40s\",\"leader-elect-retry-period\":\"5s\"}");

    private static JsonNode read(String yaml) throws Exception {
        return YAML.readTree(yaml);
    }

    /** The extraArgs of a section of a ClusterConfiguration as name to value, from either form */
    private static Map<String, String> extraArgs(JsonNode section) {
        Map<String, String> args = new HashMap<>();
        JsonNode extraArgs = section.path("extraArgs");
        if (extraArgs.isArray()) {
            extraArgs.forEach(arg -> args.put(arg.get("name").asText(), arg.get("value").asText()));
        } else {
            extraArgs.fields().forEachRemaining(e -> args.put(e.getKey(), e.getValue().asText()));
        }
        return args;
    }

    @Test
    public void theDigestOfANodeTypeOnlyCoversItsSettingsAndNotTheirOrder() {
        Map<String, String> settings = settings(ApiConstants.API_SERVER_ARGS, "{\"a\":\"1\",\"b\":\"2\"}", ApiConstants.KUBELET_CONFIG, "{\"x\":{\"b\":1,\"a\":2}}");
        Map<String, String> reordered = settings(ApiConstants.API_SERVER_ARGS, "{\"b\":\"2\",\"a\":\"1\"}", ApiConstants.KUBELET_CONFIG, "{\"x\":{\"a\":2,\"b\":1}}");
        Assert.assertEquals(KubernetesNodeSettings.digest(settings, CONTROL, false), KubernetesNodeSettings.digest(reordered, CONTROL, false));

        Map<String, String> otherApiServer = new HashMap<>(settings);
        otherApiServer.put(ApiConstants.API_SERVER_ARGS, "{\"a\":\"3\"}");
        Assert.assertNotEquals(KubernetesNodeSettings.digest(settings, CONTROL, false), KubernetesNodeSettings.digest(otherApiServer, CONTROL, false));
        // a worker only runs the kubelet
        Assert.assertEquals(KubernetesNodeSettings.digest(settings, WORKER, false), KubernetesNodeSettings.digest(otherApiServer, WORKER, false));

        Map<String, String> etcd = settings(ApiConstants.ETCD_ARGS, "{\"heartbeat-interval\":\"500\"}");
        // with external etcd the control nodes do not run etcd, the etcd nodes do
        Assert.assertEquals(KubernetesNodeSettings.digest(settings(), CONTROL, true), KubernetesNodeSettings.digest(etcd, CONTROL, true));
        Assert.assertNotEquals(KubernetesNodeSettings.digest(settings(), CONTROL, false), KubernetesNodeSettings.digest(etcd, CONTROL, false));
        Assert.assertNotEquals(KubernetesNodeSettings.digest(settings(), ETCD, true), KubernetesNodeSettings.digest(etcd, ETCD, true));
        Assert.assertEquals(Set.of("CONTROL", "WORKER", "ETCD"), KubernetesNodeSettings.digests(etcd, true).keySet());
        Assert.assertEquals(Set.of("CONTROL", "WORKER"), KubernetesNodeSettings.digests(etcd, false).keySet());
        Assert.assertEquals(KubernetesNodeSettings.digests(etcd, true), KubernetesNodeSettings.digestsFromJson(KubernetesNodeSettings.digestsToJson(KubernetesNodeSettings.digests(etcd, true))));
    }

    @Test
    public void theNamesAreThoseKubeadmGetsIncludingTheAuditDefaults() {
        Map<String, String> settings = settings(ApiConstants.API_SERVER_ARGS, "{\"enable-admission-plugins\":\"PodSecurity\"}",
                ApiConstants.KUBELET_CONFIG, "{\"shutdownGracePeriod\":\"30s\"}");
        Map<String, Set<String>> names = KubernetesNodeSettings.getNames(settings, true);
        Assert.assertEquals(Set.of("audit-log-maxage", "audit-log-maxbackup", "audit-log-maxsize", "enable-admission-plugins"), names.get(ApiConstants.API_SERVER_ARGS));
        Assert.assertEquals(Set.of("shutdownGracePeriod"), names.get(ApiConstants.KUBELET_CONFIG));
        Assert.assertEquals(Set.of(), names.get(ApiConstants.ETCD_ARGS));
        Assert.assertEquals(names, KubernetesNodeSettings.namesFromJson(KubernetesNodeSettings.namesToJson(names)));
        Assert.assertEquals("PodSecurity,NodeRestriction",
                KubernetesNodeSettings.getEffectiveArgs(settings, KubeadmConfigBuilder.Component.API_SERVER, false).get("enable-admission-plugins"));

        Map<String, Set<String>> union = KubernetesNodeSettings.union(Map.of(ApiConstants.ETCD_ARGS, Set.of("a")), Map.of(ApiConstants.ETCD_ARGS, Set.of("b"),
                ApiConstants.SCHEDULER_ARGS, Set.of("c")));
        Assert.assertEquals(Set.of("a", "b"), union.get(ApiConstants.ETCD_ARGS));
        Assert.assertEquals(Set.of("c"), union.get(ApiConstants.SCHEDULER_ARGS));
    }

    @Test
    public void theRideThroughValuesGoIntoAV1beta4ClusterConfigurationAsLists() throws Exception {
        String updated = KubernetesNodeSettings.updateClusterConfiguration(V1BETA4, RIDE_THROUGH, Map.of(), false);

        JsonNode config = read(updated);
        Assert.assertEquals(Map.of("election-timeout", "5000", "heartbeat-interval", "500"), extraArgs(config.path("etcd").path("local")));
        Assert.assertEquals("/var/lib/etcd", config.path("etcd").path("local").path("dataDir").asText());
        Assert.assertEquals(Map.of("leader-elect-lease-duration", "60s", "leader-elect-renew-deadline", "40s", "leader-elect-retry-period", "5s"),
                extraArgs(config.path("controllerManager")));
        Assert.assertEquals(extraArgs(config.path("controllerManager")), extraArgs(config.path("scheduler")));
        Assert.assertTrue(config.path("scheduler").path("extraArgs").isArray());
        // what CKS does not manage stays, with its type: a number stays a string where kubeadm wants one
        Assert.assertEquals(Map.of("profiling", "false"), extraArgs(config.path("apiServer")));
        Assert.assertTrue(config.path("apiServer").path("extraArgs").get(0).get("value").isTextual());
        Assert.assertTrue(config.path("etcd").path("local").path("extraArgs").get(0).get("value").isTextual());
        Assert.assertEquals("10.1.1.10", config.path("apiServer").path("certSANs").get(0).asText());
        Assert.assertEquals("v1.33.1", config.path("kubernetesVersion").asText());

        // nothing to do the second time
        Assert.assertNull(KubernetesNodeSettings.updateClusterConfiguration(updated, RIDE_THROUGH, KubernetesNodeSettings.getNames(RIDE_THROUGH, false), false));
    }

    @Test
    public void aClearedFlagIsRemovedAndOthersStay() throws Exception {
        String rideThrough = KubernetesNodeSettings.updateClusterConfiguration(V1BETA4, RIDE_THROUGH, Map.of(), false);
        Map<String, String> onlyEtcd = settings(ApiConstants.ETCD_ARGS, RIDE_THROUGH.get(ApiConstants.ETCD_ARGS));

        String updated = KubernetesNodeSettings.updateClusterConfiguration(rideThrough, onlyEtcd, KubernetesNodeSettings.getNames(RIDE_THROUGH, false), false);

        JsonNode config = read(updated);
        Assert.assertEquals(2, extraArgs(config.path("etcd").path("local")).size());
        Assert.assertTrue(config.path("controllerManager").path("extraArgs").isMissingNode());
        Assert.assertTrue(config.path("scheduler").path("extraArgs").isMissingNode());
        Assert.assertEquals(Map.of("profiling", "false"), extraArgs(config.path("apiServer")));
    }

    @Test
    public void theCheckpointedKubeletFieldsAreFoundWhenTheyChange() {
        Assert.assertNull(KubernetesNodeSettings.getChangedCheckpointedField(null, "{\"shutdownGracePeriod\":\"30s\"}"));
        Assert.assertNull(KubernetesNodeSettings.getChangedCheckpointedField("{\"cpuManagerPolicy\":\"static\",\"maxPods\":110}", "{\"cpuManagerPolicy\":\"static\"}"));
        Assert.assertEquals("cpuManagerPolicy", KubernetesNodeSettings.getChangedCheckpointedField(null, "{\"cpuManagerPolicy\":\"static\"}"));
        Assert.assertEquals("memoryManagerPolicy", KubernetesNodeSettings.getChangedCheckpointedField("{\"memoryManagerPolicy\":\"Static\"}", null));
        // none is the default
        Assert.assertNull(KubernetesNodeSettings.getChangedCheckpointedField("{\"cpuManagerPolicy\":\"none\",\"maxPods\":200}", "{\"maxPods\":250}"));
        // the reservations only matter to a static manager
        Assert.assertNull(KubernetesNodeSettings.getChangedCheckpointedField("{\"systemReserved\":{\"memory\":\"1Gi\"}}", "{\"systemReserved\":{\"memory\":\"2Gi\"}}"));
        Assert.assertNull(KubernetesNodeSettings.getChangedCheckpointedField("{\"cpuManagerPolicy\":\"none\",\"kubeReserved\":{\"cpu\":\"1\"}}",
                "{\"cpuManagerPolicy\":\"none\"}"));
        Assert.assertEquals("systemReserved", KubernetesNodeSettings.getChangedCheckpointedField(
                "{\"memoryManagerPolicy\":\"Static\",\"systemReserved\":{\"memory\":\"1Gi\"}}",
                "{\"memoryManagerPolicy\":\"Static\",\"systemReserved\":{\"memory\":\"2Gi\"}}"));
    }

    @Test
    public void theKubeletDefaultsAreOnlyNeededForAManagedFieldThatIsNotSet() {
        Assert.assertFalse(KubernetesNodeSettings.needsKubeletDefaults("{\"shutdownGracePeriod\":\"30s\"}", Set.of("shutdownGracePeriod")));
        Assert.assertFalse(KubernetesNodeSettings.needsKubeletDefaults(null, Set.of()));
        Assert.assertTrue(KubernetesNodeSettings.needsKubeletDefaults("{\"shutdownGracePeriod\":\"30s\"}", Set.of("shutdownGracePeriod", "maxPods")));
        Assert.assertTrue(KubernetesNodeSettings.needsKubeletDefaults(null, Set.of("maxPods")));
    }

    @Test
    public void clearingAFlagOfAComponentWithNoSectionChangesNothing() {
        // V1BETA3 has no scheduler section
        Map<String, Set<String>> managed = Map.of(ApiConstants.SCHEDULER_ARGS, Set.of("leader-elect-retry-period"));
        Assert.assertNull(KubernetesNodeSettings.updateClusterConfiguration(V1BETA3, Map.of(), managed, false));
    }

    @Test
    public void aV1beta3ClusterConfigurationWithExternalEtcdKeepsItsMapsAndGetsNoEtcdFlags() throws Exception {
        Map<String, Set<String>> managed = Map.of(ApiConstants.CONTROLLER_MANAGER_ARGS, Set.of("leader-elect-lease-duration"));
        String updated = KubernetesNodeSettings.updateClusterConfiguration(V1BETA3, RIDE_THROUGH, managed, false);

        JsonNode config = read(updated);
        Assert.assertTrue(config.path("controllerManager").path("extraArgs").isObject());
        Assert.assertEquals("60s", config.path("controllerManager").path("extraArgs").path("leader-elect-lease-duration").asText());
        Assert.assertEquals("5s", config.path("scheduler").path("extraArgs").path("leader-elect-retry-period").asText());
        Assert.assertEquals("Node,RBAC", config.path("apiServer").path("extraArgs").path("authorization-mode").asText());
        Assert.assertFalse(config.path("etcd").has("local"));
        Assert.assertEquals("http://10.1.1.20:2379", config.path("etcd").path("external").path("endpoints").get(0).asText());
    }

    @Test
    public void theKubeletConfigurationGetsTheSetFieldsAndTheDefaultsOfTheClearedOnes() throws Exception {
        ObjectNode defaults = (ObjectNode) read("kind: KubeletConfiguration\nshutdownGracePeriod: 0s\nrotateCertificates: true\n");
        String set = KubernetesNodeSettings.updateKubeletConfiguration(KUBELET, "{\"shutdownGracePeriod\":\"30s\",\"systemReserved\":{\"cpu\":\"500m\"}}",
                Set.of(), defaults);
        JsonNode config = read(set);
        Assert.assertEquals("30s", config.path("shutdownGracePeriod").asText());
        Assert.assertEquals("500m", config.path("systemReserved").path("cpu").asText());
        Assert.assertEquals("systemd", config.path("cgroupDriver").asText());
        Assert.assertTrue(config.path("rotateCertificates").isBoolean());

        String cleared = KubernetesNodeSettings.updateKubeletConfiguration(set, null, Set.of("shutdownGracePeriod", "systemReserved"), defaults);
        config = read(cleared);
        Assert.assertEquals("0s", config.path("shutdownGracePeriod").asText());
        Assert.assertFalse(config.has("systemReserved"));
        Assert.assertEquals(read(KUBELET), config);
        Assert.assertNull(KubernetesNodeSettings.updateKubeletConfiguration(cleared, null, Set.of("shutdownGracePeriod", "systemReserved"), defaults));
    }

    @Test
    public void aNodeOnlyTakesTheManagedKubeletFieldsOfTheCluster() throws Exception {
        String node = KUBELET + "staticPodPath: /etc/kubernetes/manifests\nshutdownGracePeriodCriticalPods: 10s\n";
        String cluster = KubernetesNodeSettings.updateKubeletConfiguration(KUBELET, "{\"shutdownGracePeriod\":\"30s\"}", Set.of(),
                (ObjectNode) read("kind: KubeletConfiguration\n"));

        String updated = KubernetesNodeSettings.updateNodeKubeletConfiguration(node, cluster, Set.of("shutdownGracePeriod", "systemReserved"));

        JsonNode config = read(updated);
        Assert.assertEquals("30s", config.path("shutdownGracePeriod").asText());
        // set by hand on the node, not managed
        Assert.assertEquals("10s", config.path("shutdownGracePeriodCriticalPods").asText());
        Assert.assertEquals("/etc/kubernetes/manifests", config.path("staticPodPath").asText());
        Assert.assertNull(KubernetesNodeSettings.updateNodeKubeletConfiguration(updated, cluster, Set.of("shutdownGracePeriod", "systemReserved")));
    }

    @Test
    public void theKubeletDefaultsAreTheKubeletDocumentOfKubeadm() {
        String printed = "apiVersion: kubeadm.k8s.io/v1beta4\nkind: InitConfiguration\n---\napiVersion: kubeadm.k8s.io/v1beta4\nkind: ClusterConfiguration\n"
                + "---\napiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 0s\n";
        Assert.assertEquals("0s", KubernetesNodeSettings.getKubeletDefaults(printed).path("shutdownGracePeriod").asText());
        Assert.assertThrows(CloudRuntimeException.class, () -> KubernetesNodeSettings.getKubeletDefaults("kind: InitConfiguration\n"));
        Assert.assertThrows(CloudRuntimeException.class, () -> KubernetesNodeSettings.getKubeletDefaults(null));
        Assert.assertThrows(CloudRuntimeException.class, () -> KubernetesNodeSettings.updateClusterConfiguration("- a list", RIDE_THROUGH, Map.of(), false));
    }

    @Test
    public void theNodeSpecsNameEveryManagedFlagAndTheValueOfThoseThatAreSet() {
        Map<String, Set<String>> managed = Map.of(ApiConstants.ETCD_ARGS, Set.of("snapshot-count"), ApiConstants.API_SERVER_ARGS, Set.of("oidc-issuer-url"));
        String spec = KubernetesNodeSettings.getControlNodeSpec(RIDE_THROUGH, managed, false, false);
        Assert.assertEquals(List.of(
                "etcd election-timeout=5000",
                "etcd heartbeat-interval=500",
                "etcd snapshot-count",
                "kube-apiserver oidc-issuer-url",
                "kube-controller-manager leader-elect-lease-duration=60s",
                "kube-controller-manager leader-elect-renew-deadline=40s",
                "kube-controller-manager leader-elect-retry-period=5s",
                "kube-scheduler leader-elect-lease-duration=60s",
                "kube-scheduler leader-elect-renew-deadline=40s",
                "kube-scheduler leader-elect-retry-period=5s"), List.of(spec.split("\n")));
        Assert.assertFalse(KubernetesNodeSettings.getControlNodeSpec(RIDE_THROUGH, managed, false, true).contains("etcd "));
        Assert.assertEquals("etcd election-timeout=5000\netcd heartbeat-interval=500\netcd snapshot-count\n", KubernetesNodeSettings.getEtcdNodeSpec(RIDE_THROUGH, managed));
        Assert.assertEquals("", KubernetesNodeSettings.getEtcdNodeSpec(settings(), Map.of()));
    }
}
