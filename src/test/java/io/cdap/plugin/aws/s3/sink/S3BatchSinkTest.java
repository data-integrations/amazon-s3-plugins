/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.aws.s3.sink;

import io.cdap.plugin.aws.s3.common.S3ConnectorConfig;
import io.cdap.plugin.aws.s3.common.S3Constants;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Map;

/**
 * Unit tests for {@link S3BatchSink}.
 */
public class S3BatchSinkTest {

  @Test
  public void testGetFileSystemPropertiesAppliesHadoop34CompatForCustomEndpoint() throws Exception {
    S3BatchSink.S3BatchSinkConfig config = new S3BatchSink.S3BatchSinkConfig();
    setField(config, "path", "s3a://my-bucket/out");
    setField(config, "connection", new S3ConnectorConfig("id", "secret", null, "Access Credentials", null));
    setField(config, "fileSystemProperties", "{\"fs.s3a.endpoint\":\"http://minio.local:9000\"}");

    Map<String, String> props = new S3BatchSink(config).getFileSystemProperties(null);
    Assert.assertEquals("us-east-1", props.get(S3Constants.S3A_ENDPOINT_REGION));
  }

  @Test
  public void testGetFileSystemPropertiesForwardsConnectionRegion() throws Exception {
    S3BatchSink.S3BatchSinkConfig config = new S3BatchSink.S3BatchSinkConfig();
    setField(config, "path", "s3a://my-bucket/out");
    setField(config, "connection", new S3ConnectorConfig("id", "secret", null, "Access Credentials", "us-gov-west-1"));
    setField(config, "fileSystemProperties", "{}");

    Map<String, String> props = new S3BatchSink(config).getFileSystemProperties(null);
    Assert.assertEquals("us-gov-west-1", props.get(S3Constants.S3A_ENDPOINT_REGION));
  }

  private static void setField(Object target, String name, Object value) throws Exception {
    Field f = target.getClass().getDeclaredField(name);
    f.setAccessible(true);
    f.set(target, value);
  }
}
