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

import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import java.io.IOException;
import java.nio.ByteBuffer;

/** GCS writer using Application Default Credentials, including GKE metadata credentials. */
public class GcsBlobWriter implements BlobWriter {
    private final String bucket;
    private final Storage storage;

    public GcsBlobWriter(String bucket) {
        this(bucket, StorageOptions.getDefaultInstance().getService());
    }

    GcsBlobWriter(String bucket, Storage storage) {
        this.bucket = bucket;
        this.storage = storage;
    }

    @Override
    public void uploadBlob(String key, ByteBuffer payload) {
        byte[] content = new byte[payload.remaining()];
        payload.duplicate().get(content);
        storage.create(BlobInfo.newBuilder(bucket, key).build(), content);
    }

    @Override
    public void close() throws IOException {
        try {
            storage.close();
        } catch (Exception e) {
            throw new IOException("Failed to close GCS storage", e);
        }
    }
}
