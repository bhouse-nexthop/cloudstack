# -- coding: utf-8 --
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.


def merge(dbag, data):
    """ The list replaces what the router had: it always holds every private BGP peer of the VPC """
    dbag.clear()
    dbag['local_asn'] = data.get('local_asn')
    dbag['max_prefixes'] = data.get('max_prefixes')
    dbag['peers'] = {}
    for peer in data.get('peers') or []:
        dbag['peers'][peer['uplink']] = peer
    return dbag
