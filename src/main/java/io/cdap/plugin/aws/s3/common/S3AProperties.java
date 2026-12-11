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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;

import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * Normalizes S3A filesystem properties for compatibility with Hadoop 3.4 / AWS SDK v2 while preserving
 * Hadoop 3.3 / AWS SDK v1 behavior on Dataproc clusters.
 */
public final class S3AProperties {

  static final String DEFAULT_CUSTOM_ENDPOINT_REGION = "us-east-1";

  private static final String BUCKET_PREFIX = "fs.s3a.bucket.";
  private static final String BUCKET_ENDPOINT_SUFFIX = ".endpoint";
  private static final String BUCKET_PROVIDER_SUFFIX = ".aws.credentials.provider";

  // Matches AWS VPC interface endpoints such as vpce-1234.s3.eu-west-1.vpce.amazonaws.com(.cn).
  private static final Pattern AWS_VPCE_REGION_PATTERN = Pattern.compile(
    "(?:^|\\.)s3\\.([a-z]{2}(?:-[a-z]+)+-\\d+)\\.vpce\\.amazonaws\\.com(?:\\.cn)?$");

  // Matches regional AWS S3 endpoints across commercial, GovCloud, China, FIPS, and dualstack forms.
  private static final Pattern AWS_REGIONAL_ENDPOINT_PATTERN = Pattern.compile(
    "^(?:.+\\.)?s3(?:[.-](?:fips|dualstack|external|control|accesspoint|outposts))*"
      + "[.-]([a-z]{2}(?:-[a-z]+)+-\\d+)\\.amazonaws\\.com(?:\\.cn)?$");

  // Hadoop 3.3 (SDK v1) also takes the region from non-AWS hosts shaped like s3.<region>.<vendor>.
  private static final Pattern S3_HOST_REGION_HINT_PATTERN = Pattern.compile("^(?:.+\\.)?s3[.-]([a-z0-9-]+)\\.");

  // Standard AWS SDK v1 credential provider classes not mapped by Hadoop 3.4.3's built-in V1->V2 map.
  // Adding these to fs.s3a.aws.credentials.provider.mapping lets Hadoop 3.4 resolve the SDK v2 equivalents
  // while leaving fs.s3a.aws.credentials.provider untouched for Hadoop 3.3 / SDK v1 clusters.
  static final Map<String, String> UNMAPPED_V1_TO_V2_CREDENTIAL_PROVIDERS =
    ImmutableMap.<String, String>builder()
      .put("com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
           "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider")
      .put("com.amazonaws.auth.WebIdentityTokenCredentialsProvider",
           "software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider")
      .put("com.amazonaws.auth.ContainerCredentialsProvider",
           "software.amazon.awssdk.auth.credentials.ContainerCredentialsProvider")
      .put("com.amazonaws.auth.SystemPropertiesCredentialsProvider",
           "software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider")
      .build();

  private S3AProperties() {
  }

  /**
   * Populates {@code fs.s3a.endpoint.region} and {@code fs.s3a.aws.credentials.provider.mapping} when needed
   * to keep Hadoop 3.3 / AWS SDK v1 configurations working under Hadoop 3.4 / AWS SDK v2:
   * <ul>
   *   <li>When {@code fs.s3a.endpoint} is set without {@code fs.s3a.endpoint.region}, resolves the region from
   *       AWS regional/China/GovCloud endpoints (even when written with an {@code https://} scheme) and defaults
   *       non-AWS S3-compatible endpoints to {@code us-east-1} (matching Hadoop 3.3).</li>
   *   <li>When {@code fs.s3a.aws.credentials.provider} references standard AWS SDK v1 classes that Hadoop 3.4
   *       does not map by default, adds their SDK v2 mappings to {@code fs.s3a.aws.credentials.provider.mapping}
   *       without modifying {@code fs.s3a.aws.credentials.provider} or overriding user-supplied mappings.</li>
   * </ul>
   */
  public static void applyHadoop34CompatProperties(Map<String, String> properties) {
    applyEndpointRegions(properties);
    applyCredentialProviderMappings(properties);
  }

  private static void applyEndpointRegions(Map<String, String> properties) {
    boolean hasGlobalRegion = properties.containsKey(S3Constants.S3A_ENDPOINT_REGION)
      && properties.get(S3Constants.S3A_ENDPOINT_REGION) != null;

    boolean derivedGlobalRegion = false;
    if (!hasGlobalRegion) {
      String endpoint = trimToNull(properties.get(S3Constants.S3A_ENDPOINT));
      if (endpoint != null) {
        String resolved = resolveRegionForEndpoint(endpoint);
        if (resolved != null) {
          properties.put(S3Constants.S3A_ENDPOINT_REGION, resolved);
          derivedGlobalRegion = true;
        }
      }
    }

    // Handle per-bucket endpoints; with a global region set, only AWS endpoints get their own region.
    List<String> keys = new ArrayList<>(properties.keySet());
    for (String key : keys) {
      if (key.startsWith(BUCKET_PREFIX) && key.endsWith(BUCKET_ENDPOINT_SUFFIX)
        && !key.endsWith(".assumed.role.sts.endpoint")
        && key.length() > BUCKET_PREFIX.length() + BUCKET_ENDPOINT_SUFFIX.length()) {
        String bucketRegionKey = key + ".region";
        if (properties.containsKey(bucketRegionKey) && properties.get(bucketRegionKey) != null) {
          continue;
        }
        String bucketEndpoint = trimToNull(properties.get(key));
        if (bucketEndpoint != null) {
          String resolved = hasGlobalRegion
            ? resolveAwsRegionFromEndpoint(bucketEndpoint)
            : resolveRegionForEndpoint(bucketEndpoint);
          if (resolved != null) {
            properties.put(bucketRegionKey, resolved);
          } else if (derivedGlobalRegion && isCanonicalGlobalAwsEndpoint(bucketEndpoint)) {
            // Use a space rather than "" so Hadoop Configuration XML serialization preserves the override;
            // S3A reads fs.s3a.endpoint.region with getTrimmed(), reducing it to "".
            properties.put(bucketRegionKey, " ");
          }
        }
      }
    }
  }

  @Nullable
  static String resolveRegionForEndpoint(String endpoint) {
    String host = extractHost(endpoint);
    if (host == null) {
      return DEFAULT_CUSTOM_ENDPOINT_REGION;
    }

    if ("s3.amazonaws.com".equals(host)) {
      // Leave the region unset so the global endpoint keeps cross-region bucket discovery.
      return null;
    }

    String awsRegion = resolveAwsRegionFromHost(host);
    if (awsRegion != null) {
      return awsRegion;
    }

    if (host.endsWith(".amazonaws.com") || host.endsWith(".amazonaws.com.cn")) {
      // Other AWS hosts (e.g. Transfer Acceleration): leave the region to Hadoop, as in 6.11.1.
      return "s3-external-1.amazonaws.com".equals(host) ? DEFAULT_CUSTOM_ENDPOINT_REGION : null;
    }

    Matcher hintMatcher = S3_HOST_REGION_HINT_PATTERN.matcher(host);
    if (hintMatcher.find()) {
      return hintMatcher.group(1);
    }

    // Other custom / S3-compatible endpoints (GCS XML, MinIO, Ceph, Dell ECS, etc.) use us-east-1, as in Hadoop 3.3.
    return DEFAULT_CUSTOM_ENDPOINT_REGION;
  }

  @Nullable
  static String resolveAwsRegionFromEndpoint(String endpoint) {
    String host = extractHost(endpoint);
    return host == null ? null : resolveAwsRegionFromHost(host);
  }

  @Nullable
  private static String resolveAwsRegionFromHost(String host) {
    Matcher vpceMatcher = AWS_VPCE_REGION_PATTERN.matcher(host);
    if (vpceMatcher.find()) {
      return vpceMatcher.group(1);
    }

    Matcher awsMatcher = AWS_REGIONAL_ENDPOINT_PATTERN.matcher(host);
    return awsMatcher.matches() ? awsMatcher.group(1) : null;
  }

  private static boolean isCanonicalGlobalAwsEndpoint(String endpoint) {
    // Only s3.amazonaws.com triggers Hadoop 3.4's central-endpoint default. Exact lowercase matching
    // is required because DefaultS3ClientFactory checks endsWith("s3.amazonaws.com") case-sensitively.
    return "s3.amazonaws.com".equals(endpoint)
      || "https://s3.amazonaws.com".equals(endpoint)
      || "http://s3.amazonaws.com".equals(endpoint);
  }

  @Nullable
  static String extractHost(String endpoint) {
    String trimmed = endpoint.trim();
    if (trimmed.isEmpty()) {
      return null;
    }
    String withScheme = trimmed.contains("://") ? trimmed : "https://" + trimmed;
    try {
      String host = URI.create(withScheme).getHost();
      if (!Strings.isNullOrEmpty(host)) {
        return host.toLowerCase(Locale.ROOT);
      }
    } catch (IllegalArgumentException ignored) {
      // Fall through to manual host extraction.
    }
    String withoutScheme = trimmed.replaceFirst("^[a-zA-Z][a-zA-Z0-9+.-]*://", "");
    int slashIdx = withoutScheme.indexOf('/');
    String authority = slashIdx >= 0 ? withoutScheme.substring(0, slashIdx) : withoutScheme;
    int colonIdx = authority.startsWith("[") ? authority.indexOf("]:") : authority.indexOf(':');
    if (authority.startsWith("[") && colonIdx >= 0) {
      colonIdx++;
    }
    String host = colonIdx >= 0 ? authority.substring(0, colonIdx) : authority;
    return host.isEmpty() ? null : host.toLowerCase(Locale.ROOT);
  }

  private static void applyCredentialProviderMappings(Map<String, String> properties) {
    List<String> configuredProviders = new ArrayList<>();
    collectProviderValues(properties.get(S3Constants.S3A_CREDENTIAL_PROVIDERS), configuredProviders);
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      if (key.startsWith(BUCKET_PREFIX) && key.endsWith(BUCKET_PROVIDER_SUFFIX)) {
        collectProviderValues(entry.getValue(), configuredProviders);
      }
    }
    if (configuredProviders.isEmpty()) {
      return;
    }

    Map<String, String> mappings = parseMapping(properties.get(S3Constants.S3A_CREDENTIAL_PROVIDER_MAPPING));
    boolean modified = false;
    for (String provider : configuredProviders) {
      String v2Class = UNMAPPED_V1_TO_V2_CREDENTIAL_PROVIDERS.get(provider);
      if (v2Class != null && !mappings.containsKey(provider)) {
        mappings.put(provider, v2Class);
        modified = true;
      }
    }
    if (modified) {
      properties.put(S3Constants.S3A_CREDENTIAL_PROVIDER_MAPPING, formatMapping(mappings));
    }
  }

  private static void collectProviderValues(@Nullable String value, List<String> out) {
    if (Strings.isNullOrEmpty(value)) {
      return;
    }
    for (String part : value.split(",")) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        out.add(trimmed);
      }
    }
  }

  private static Map<String, String> parseMapping(@Nullable String value) {
    Map<String, String> result = new LinkedHashMap<>();
    if (Strings.isNullOrEmpty(value)) {
      return result;
    }
    for (String pair : value.split(",")) {
      int eq = pair.indexOf('=');
      if (eq > 0 && eq < pair.length() - 1) {
        String key = pair.substring(0, eq).trim();
        String val = pair.substring(eq + 1).trim();
        if (!key.isEmpty() && !val.isEmpty()) {
          result.put(key, val);
        }
      }
    }
    return result;
  }

  private static String formatMapping(Map<String, String> mappings) {
    StringBuilder sb = new StringBuilder();
    for (Map.Entry<String, String> entry : mappings.entrySet()) {
      if (sb.length() > 0) {
        sb.append(',');
      }
      sb.append(entry.getKey()).append('=').append(entry.getValue());
    }
    return sb.toString();
  }

  @Nullable
  private static String trimToNull(@Nullable String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }
}
