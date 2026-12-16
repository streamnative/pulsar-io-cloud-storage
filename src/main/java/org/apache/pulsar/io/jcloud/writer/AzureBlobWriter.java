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

import static org.apache.commons.lang3.StringUtils.isNotEmpty;
import com.azure.core.util.BinaryData;
import com.azure.identity.WorkloadIdentityCredentialBuilder;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.common.StorageSharedKeyCredential;
import java.io.IOException;
import java.nio.ByteBuffer;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.io.jcloud.sink.CloudStorageSinkConfig;

/**
 * An implementation of BlobWriter that uses the native Azure-SDK.
 */
@Slf4j
public class AzureBlobWriter implements BlobWriter {

    private final BlobContainerClient containerClient;

    public AzureBlobWriter(CloudStorageSinkConfig sinkConfig) {
        BlobContainerClientBuilder containerClientBuilder = new BlobContainerClientBuilder();
        containerClientBuilder.containerName(sinkConfig.getBucket());

        if (sinkConfig.isUseDefaultCredentials()) {
            // Send bearer tokens only to the Azure Blob endpoint of the selected account.
            containerClientBuilder.endpoint("https://" + sinkConfig.getAzureStorageAccountName()
                    + ".blob.core.windows.net");
            containerClientBuilder.credential(new WorkloadIdentityCredentialBuilder().build());
        } else if (isNotEmpty(sinkConfig.getAzureStorageAccountConnectionString())) {
            containerClientBuilder.connectionString(sinkConfig.getAzureStorageAccountConnectionString());
        } else if (isNotEmpty(sinkConfig.getAzureStorageAccountSASToken())) {
            containerClientBuilder.endpoint(sinkConfig.getEndpoint());
            containerClientBuilder.sasToken(sinkConfig.getAzureStorageAccountSASToken());
        } else if (isNotEmpty(sinkConfig.getAzureStorageAccountName())
                              && isNotEmpty(sinkConfig.getAzureStorageAccountKey())) {
            containerClientBuilder.endpoint(sinkConfig.getEndpoint());
            containerClientBuilder.credential(new StorageSharedKeyCredential(sinkConfig.getAzureStorageAccountName(),
                    sinkConfig.getAzureStorageAccountKey()));
        } else {
            throw new IllegalArgumentException("Either azureStorageAccountSASToken or "
                    + "azureStorageAccountName and azureStorageAccountKey or "
                    + "azureStorageAccountConnectionString must be set.");
        }

        this.containerClient = containerClientBuilder.buildClient();
    }

    @Override
    public void uploadBlob(String key, ByteBuffer payload) throws IOException {
        BlobClient blobClient = this.containerClient.getBlobClient(key);
        // Allow overwriting files. In extreme cases, if the connector restarts,
        // some messages may have been written to storage but not yet acknowledged.
        // Then will receive again, the same file names might be generated.
        // Overwriting these files ensures that messages are not lost and are successfully written.
        blobClient.upload(BinaryData.fromBytes(payload.array()), true);
    }

    @Override
    public void close() throws IOException {
    }
}
