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
package com.cloud.network.vpc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import java.util.Arrays;
import java.util.List;

import org.junit.Test;
import org.mockito.Mockito;

import com.cloud.exception.InvalidParameterValueException;

public class PrivateBgpSettingsTest {

    private final Vpc vpc = Mockito.mock(Vpc.class);

    @Test
    public void validatePeerAsnRefusesAVpcWithoutAnAsNumber() {
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePeerAsn(65001, null, vpc));
    }

    @Test
    public void validatePeerAsnRefusesTheVpcsOwnAndOutOfRange() {
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePeerAsn(65000, 65000L, vpc));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePeerAsn(0, 65000L, vpc));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePeerAsn(4294967296L, 65000L, vpc));
        PrivateBgpSettings.validatePeerAsn(4294967295L, 65000L, vpc);
        PrivateBgpSettings.validatePeerAsn(1, 65000L, vpc);
    }

    @Test
    public void validatePasswordTakesOnePrintableWord() {
        assertNull(PrivateBgpSettings.validatePassword(null));
        assertNull(PrivateBgpSettings.validatePassword(""));
        assertEquals("s3cr!t#", PrivateBgpSettings.validatePassword("s3cr!t#"));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePassword("two words"));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePassword("line\nbreak"));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePassword("café"));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.validatePassword("x".repeat(81)));
        assertEquals(80, PrivateBgpSettings.validatePassword("x".repeat(80)).length());
    }

    @Test
    public void acceptCidrsNormalizesAndRefusesADefaultRoute() {
        assertNull(PrivateBgpSettings.acceptCidrs(null));
        assertNull(PrivateBgpSettings.acceptCidrs(List.of()));
        assertNull(PrivateBgpSettings.acceptCidrs(Arrays.asList(" ", "")));
        assertEquals("10.1.0.0/16,172.16.0.0/12", PrivateBgpSettings.acceptCidrs(List.of("10.1.2.3/16", " 172.16.0.0/12 ")));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.acceptCidrs(List.of("0.0.0.0/0")));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.acceptCidrs(List.of("10.0.0.0/33")));
        assertThrows(InvalidParameterValueException.class, () -> PrivateBgpSettings.acceptCidrs(List.of("fd00::/8")));
    }
}
