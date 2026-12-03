/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.scm.net;

import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import static org.apache.hadoop.hdds.scm.net.NetConstants.LEAF_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.RACK_SCHEMA;
import static org.apache.hadoop.hdds.scm.net.NetConstants.ROOT_SCHEMA;

/** Test the network topology functions. */
public class NetworkTopologyTestUtil {
  public static NetworkTopologyImpl newNetworkTopologyImpl() {
    return newNetworkTopologyImpl(true, null, ROOT_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA);
  }

  public static NetworkTopologyImpl newNetworkTopologyImpl(boolean enforce,
      Consumer<List<? extends Node>> shuffleOperation, NodeSchema... nodeSchemas) {
    final NodeSchemaManager manager = initNodeSchemaManager(enforce, nodeSchemas);
    return new NetworkTopologyImpl(manager, null, shuffleOperation);
  }

  public static NetworkTopologyImpl newNetworkTopologyImpl(String schemaFile, InnerNode clusterTree) {
    return new NetworkTopologyImpl(NodeSchemaManager.init(schemaFile), clusterTree, null);
  }

  public static NodeSchemaManager initNodeSchemaManager(boolean enforce) {
    return initNodeSchemaManager(enforce, ROOT_SCHEMA, RACK_SCHEMA, LEAF_SCHEMA);
  }

  public static NodeSchemaManager initNodeSchemaManager(boolean enforce, NodeSchema... schemas) {
    return NodeSchemaManager.setInstance(new NodeSchemaManager(Arrays.asList(schemas), enforce));
  }
}