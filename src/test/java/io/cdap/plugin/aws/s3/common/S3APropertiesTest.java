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

package io.cdap.plugin.aws.s3.common;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

/**
 * Unit tests for {@link S3AProperties}.
 */
public class S3APropertiesTest {

  @Test
  public void testCustomEndpointsDefaultToUsEast1WhenNoRegionConfigured() {
    for (String endpoint : new String[] {
      "https://storage.googleapis.com",
      "storage.googleapis.com",
      "http://minio.local:9000",
      "https://ceph.internal.example.com:8443/prefix"
    }) {
      Map<String, String> props = new HashMap<>();
      props.put(S3Constants.S3A_ENDPOINT, endpoint);
      S3AProperties.applyHadoop34CompatProperties(props);
      Assert.assertEquals("Endpoint " + endpoint, "us-east-1", props.get(S3Constants.S3A_ENDPOINT_REGION));
    }
  }

  @Test
  public void testGlobalAndPerBucketCustomEndpointsDefaultToUsEast1() {
    Map<String, String> props = new HashMap<>();
    props.put(S3Constants.S3A_ENDPOINT, "http://minio.local:9000");
    props.put("fs.s3a.bucket.minio-bkt.endpoint", "http://minio.local:9000");
    S3AProperties.applyHadoop34CompatProperties(props);
    Assert.assertEquals("us-east-1", props.get(S3Constants.S3A_ENDPOINT_REGION));
    Assert.assertEquals("us-east-1", props.get("fs.s3a.bucket.minio-bkt.endpoint.region"));
  }

  @Test
  public void testChinaAndGovCloudEndpointsWithSchemeExtractRegion() {
    Map<String, String> cases = new HashMap<>();
    cases.put("https://s3.cn-northwest-1.amazonaws.com.cn", "cn-northwest-1");
    cases.put("https://s3.cn-north-1.amazonaws.com.cn", "cn-north-1");
    cases.put("s3.cn-northwest-1.amazonaws.com.cn", "cn-northwest-1");
    cases.put("https://s3.dualstack.cn-north-1.amazonaws.com.cn", "cn-north-1");
    cases.put("https://s3.us-gov-west-1.amazonaws.com", "us-gov-west-1");
    cases.put("https://s3-fips.us-gov-east-1.amazonaws.com", "us-gov-east-1");
    cases.put("https://s3-fips.dualstack.us-gov-west-1.amazonaws.com", "us-gov-west-1");
    cases.put("https://s3-eu-west-1.amazonaws.com", "eu-west-1");
    cases.put("https://s3-external-1.amazonaws.com", "us-east-1");
    cases.put("https://bucket.vpce-12345.s3.ap-southeast-1.vpce.amazonaws.com", "ap-southeast-1");

    for (Map.Entry<String, String> entry : cases.entrySet()) {
      Map<String, String> props = new HashMap<>();
      props.put(S3Constants.S3A_ENDPOINT, entry.getKey());
      S3AProperties.applyHadoop34CompatProperties(props);
      Assert.assertEquals("Endpoint " + entry.getKey(), entry.getValue(),
                          props.get(S3Constants.S3A_ENDPOINT_REGION));
    }
  }

  @Test
  public void testS3StyleVendorEndpointsUseHostRegion() {
    Map<String, String> cases = new HashMap<>();
    cases.put("https://s3.us-west-004.backblazeb2.com", "us-west-004");
    cases.put("https://s3.eu-central-1.wasabisys.com", "eu-central-1");
    cases.put("https://s3.us-south.cloud-object-storage.appdomain.cloud", "us-south");
    for (Map.Entry<String, String> entry : cases.entrySet()) {
      Map<String, String> props = new HashMap<>();
      props.put(S3Constants.S3A_ENDPOINT, entry.getKey());
      S3AProperties.applyHadoop34CompatProperties(props);
      Assert.assertEquals("Endpoint " + entry.getKey(), entry.getValue(),
                          props.get(S3Constants.S3A_ENDPOINT_REGION));
    }
  }

  @Test
  public void testOutpostsAndUnparsedAwsEndpoints() {
    Map<String, String> outposts = new HashMap<>();
    outposts.put(S3Constants.S3A_ENDPOINT, "https://op-01ac5d28a6a232904.s3-outposts.us-west-2.amazonaws.com");
    S3AProperties.applyHadoop34CompatProperties(outposts);
    Assert.assertEquals("us-west-2", outposts.get(S3Constants.S3A_ENDPOINT_REGION));

    for (String endpoint : new String[] {
      "https://s3-accelerate.amazonaws.com", "https://s3-accelerate.dualstack.amazonaws.com"}) {
      Map<String, String> props = new HashMap<>();
      props.put(S3Constants.S3A_ENDPOINT, endpoint);
      S3AProperties.applyHadoop34CompatProperties(props);
      Assert.assertFalse("Endpoint " + endpoint, props.containsKey(S3Constants.S3A_ENDPOINT_REGION));
    }
  }

  @Test
  public void testPerBucketStsEndpointIsIgnored() {
    Map<String, String> props = new HashMap<>();
    props.put("fs.s3a.bucket.role-bkt.assumed.role.sts.endpoint", "https://sts.eu-west-1.amazonaws.com");
    S3AProperties.applyHadoop34CompatProperties(props);
    Assert.assertFalse(props.containsKey("fs.s3a.bucket.role-bkt.assumed.role.sts.endpoint.region"));
  }

  @Test
  public void testExplicitEndpointRegionIsPreservedIncludingEmptyString() {
    Map<String, String> props = new HashMap<>();
    props.put(S3Constants.S3A_ENDPOINT, "https://storage.googleapis.com");
    props.put(S3Constants.S3A_ENDPOINT_REGION, "eu-central-1");
    S3AProperties.applyHadoop34CompatProperties(props);
    Assert.assertEquals("eu-central-1", props.get(S3Constants.S3A_ENDPOINT_REGION));

    Map<String, String> emptyRegionProps = new HashMap<>();
    emptyRegionProps.put(S3Constants.S3A_ENDPOINT, "https://storage.googleapis.com");
    emptyRegionProps.put(S3Constants.S3A_ENDPOINT_REGION, "");
    S3AProperties.applyHadoop34CompatProperties(emptyRegionProps);
    Assert.assertEquals("", emptyRegionProps.get(S3Constants.S3A_ENDPOINT_REGION));
  }

  @Test
  public void testNoEndpointLeavesRegionUnset() {
    Map<String, String> props = new HashMap<>();
    S3AProperties.applyHadoop34CompatProperties(props);
    Assert.assertFalse(props.containsKey(S3Constants.S3A_ENDPOINT_REGION));
  }

  @Test
  public void testCentralEndpointLeavesRegionUnset() {
    Map<String, String> props = new HashMap<>();
    props.put(S3Constants.S3A_ENDPOINT, "https://s3.amazonaws.com");
    S3AProperties.applyHadoop34CompatProperties(props);
    Assert.assertFalse(props.containsKey(S3Constants.S3A_ENDPOINT_REGION));
  }

  @Test
  public void testPerBucketEndpointSetsPerBucketRegion() {
    Map<String, String> props = new HashMap<>();
    props.put("fs.s3a.bucket.china-bkt.endpoint", "https://s3.cn-north-1.amazonaws.com.cn");
    props.put("fs.s3a.bucket.minio-bkt.endpoint", "http://minio.local:9000");
    props.put("fs.s3a.bucket.explicit-bkt.endpoint", "http://minio.local:9000");
    props.put("fs.s3a.bucket.explicit-bkt.endpoint.region", "ap-south-1");

    S3AProperties.applyHadoop34CompatProperties(props);

    Assert.assertEquals("cn-north-1", props.get("fs.s3a.bucket.china-bkt.endpoint.region"));
    Assert.assertEquals("us-east-1", props.get("fs.s3a.bucket.minio-bkt.endpoint.region"));
    Assert.assertEquals("ap-south-1", props.get("fs.s3a.bucket.explicit-bkt.endpoint.region"));
  }

  @Test
  public void testPerBucketAwsEndpointSetsRegionWhenGlobalRegionIsSet() {
    Map<String, String> props = new HashMap<>();
    props.put(S3Constants.S3A_ENDPOINT_REGION, "us-east-1");
    props.put("fs.s3a.bucket.eu-bkt.endpoint", "https://s3.eu-west-1.amazonaws.com");
    props.put("fs.s3a.bucket.vpce-bkt.endpoint", "https://bucket.vpce-12345.s3.ap-southeast-1.vpce.amazonaws.com");
    props.put("fs.s3a.bucket.minio-bkt.endpoint", "http://minio.local:9000");
    props.put("fs.s3a.bucket.central-bkt.endpoint", "https://s3.amazonaws.com");
    props.put("fs.s3a.bucket.explicit-bkt.endpoint", "https://s3.eu-west-1.amazonaws.com");
    props.put("fs.s3a.bucket.explicit-bkt.endpoint.region", "ap-south-1");

    S3AProperties.applyHadoop34CompatProperties(props);

    Assert.assertEquals("us-east-1", props.get(S3Constants.S3A_ENDPOINT_REGION));
    Assert.assertEquals("eu-west-1", props.get("fs.s3a.bucket.eu-bkt.endpoint.region"));
    Assert.assertEquals("ap-southeast-1", props.get("fs.s3a.bucket.vpce-bkt.endpoint.region"));
    // Custom and central endpoints keep using the global region.
    Assert.assertFalse(props.containsKey("fs.s3a.bucket.minio-bkt.endpoint.region"));
    Assert.assertFalse(props.containsKey("fs.s3a.bucket.central-bkt.endpoint.region"));
    Assert.assertEquals("ap-south-1", props.get("fs.s3a.bucket.explicit-bkt.endpoint.region"));
  }

  @Test
  public void testExtractHostHandlesIpv6LiteralInManualFallback() {
    // The space makes java.net.URI reject the endpoint, so the manual host extraction is used.
    Assert.assertEquals("[::1]", S3AProperties.extractHost("http://[::1]:8080/a b"));
    Assert.assertEquals("[::1]", S3AProperties.extractHost("http://[::1]/a b"));
    Assert.assertEquals("minio.local", S3AProperties.extractHost("http://minio.local:9000/a b"));
  }

  @Test
  public void testUnmappedV1CredentialProvidersAddedToMappingWithoutMutatingProviderList() {
    String providers = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider, "
      + "com.amazonaws.auth.DefaultAWSCredentialsProviderChain, "
      + "com.amazonaws.auth.WebIdentityTokenCredentialsProvider, "
      + "com.amazonaws.auth.ContainerCredentialsProvider, "
      + "com.amazonaws.auth.SystemPropertiesCredentialsProvider";
    Map<String, String> props = new HashMap<>();
    props.put(S3Constants.S3A_CREDENTIAL_PROVIDERS, providers);

    S3AProperties.applyHadoop34CompatProperties(props);

    // Original provider list stays intact for Hadoop 3.3 / SDK v1 Dataproc clusters.
    Assert.assertEquals(providers, props.get(S3Constants.S3A_CREDENTIAL_PROVIDERS));
    String mapping = props.get(S3Constants.S3A_CREDENTIAL_PROVIDER_MAPPING);
    Assert.assertNotNull(mapping);
    Assert.assertTrue(mapping.contains(
      "com.amazonaws.auth.DefaultAWSCredentialsProviderChain="
        + "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider"));
    Assert.assertTrue(mapping.contains(
      "com.amazonaws.auth.WebIdentityTokenCredentialsProvider="
        + "software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider"));
    Assert.assertTrue(mapping.contains(
      "com.amazonaws.auth.ContainerCredentialsProvider="
        + "software.amazon.awssdk.auth.credentials.ContainerCredentialsProvider"));
    Assert.assertTrue(mapping.contains(
      "com.amazonaws.auth.SystemPropertiesCredentialsProvider="
        + "software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider"));
  }

  @Test
  public void testPerBucketV1CredentialProviderAddedToMapping() {
    Map<String, String> props = new HashMap<>();
    props.put("fs.s3a.bucket.web-bkt.aws.credentials.provider",
              "com.amazonaws.auth.WebIdentityTokenCredentialsProvider");

    S3AProperties.applyHadoop34CompatProperties(props);

    Assert.assertEquals("com.amazonaws.auth.WebIdentityTokenCredentialsProvider",
                        props.get("fs.s3a.bucket.web-bkt.aws.credentials.provider"));
    Assert.assertEquals(
      "com.amazonaws.auth.WebIdentityTokenCredentialsProvider="
        + "software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider",
      props.get(S3Constants.S3A_CREDENTIAL_PROVIDER_MAPPING));
  }

  @Test
  public void testUserCredentialProviderMappingIsPreserved() {
    Map<String, String> props = new HashMap<>();
    props.put(S3Constants.S3A_CREDENTIAL_PROVIDERS,
              "com.amazonaws.auth.DefaultAWSCredentialsProviderChain,"
                + "com.amazonaws.auth.SystemPropertiesCredentialsProvider");
    props.put(S3Constants.S3A_CREDENTIAL_PROVIDER_MAPPING,
              "com.amazonaws.auth.DefaultAWSCredentialsProviderChain=com.example.CustomV2Provider");

    S3AProperties.applyHadoop34CompatProperties(props);

    String mapping = props.get(S3Constants.S3A_CREDENTIAL_PROVIDER_MAPPING);
    Assert.assertEquals(
      "com.amazonaws.auth.DefaultAWSCredentialsProviderChain=com.example.CustomV2Provider,"
        + "com.amazonaws.auth.SystemPropertiesCredentialsProvider="
        + "software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider",
      mapping);
  }

  @Test
  public void testNoMappingAddedForStandardHadoopProviders() {
    Map<String, String> props = new HashMap<>();
    props.put(S3Constants.S3A_CREDENTIAL_PROVIDERS, S3Constants.S3A_SIMPLE_CREDENTIAL_PROVIDERS);
    S3AProperties.applyHadoop34CompatProperties(props);
    Assert.assertFalse(props.containsKey(S3Constants.S3A_CREDENTIAL_PROVIDER_MAPPING));
  }
}
