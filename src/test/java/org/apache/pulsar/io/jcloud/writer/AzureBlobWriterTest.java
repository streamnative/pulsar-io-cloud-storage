/**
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
package org.apache.pulsar.io.jcloud.writer;

import static org.apache.pulsar.io.jcloud.BlobStoreAbstractConfig.PROVIDER_AZURE;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.io.jcloud.sink.CloudStorageSinkConfig;
import org.junit.Test;

/**
 * Sanity Test for {@link AzureBlobWriter}.
 */
public class AzureBlobWriterTest {

    private Map<String, Object> config() {
        Map<String, Object> config = new HashMap<>();
        config.put("provider", PROVIDER_AZURE);
        config.put("azureStorageAccountName", "azureName");
        config.put("azureStorageAccountKey", "azureKey");
        config.put("bucket", "test");
        config.put("endpoint", "https://justatest.blob.core.windows.net/");
        config.put("formatType", "avro");
        config.put("partitionerType", "default");
        config.put("timePartitionPattern", "yyyy-MM-dd");
        config.put("timePartitionDuration", "2d");
        config.put("batchSize", 10);
        return config;
    }

    @Test
    public void initTest() throws IOException {
        CloudStorageSinkConfig cloudStorageSinkConfig = CloudStorageSinkConfig.load(config());
        cloudStorageSinkConfig.validate();

        AzureBlobWriter writer = new AzureBlobWriter(cloudStorageSinkConfig);
        writer.close();
    }

    @Test
    public void workloadIdentityNeedsOnlyAccountName() throws IOException {
        Map<String, Object> config = config();
        config.remove("azureStorageAccountKey");
        config.remove("endpoint");
        config.put("azureStorageAccountName", "testaccount");
        config.put("useDefaultCredentials", true);
        CloudStorageSinkConfig.load(config).validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void workloadIdentityRejectsSharedKey() throws IOException {
        Map<String, Object> config = config();
        config.put("azureStorageAccountName", "testaccount");
        config.put("useDefaultCredentials", true);
        CloudStorageSinkConfig.load(config).validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void workloadIdentityRejectsInvalidAccount() throws IOException {
        Map<String, Object> config = config();
        config.remove("azureStorageAccountKey");
        config.put("azureStorageAccountName", "example.invalid/path");
        config.put("useDefaultCredentials", true);
        CloudStorageSinkConfig.load(config).validate();
    }
}
