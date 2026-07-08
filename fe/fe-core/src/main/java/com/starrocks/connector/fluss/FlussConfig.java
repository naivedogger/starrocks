// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.connector.fluss;

import com.starrocks.connector.config.Config;
import com.starrocks.connector.config.ConnectorConfig;

public class FlussConfig extends ConnectorConfig {
    public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";
    public static final String METADATA_TIMEOUT_MS = "metadata.timeout.ms";
    public static final String SCAN_MODE = "scan.mode";
    public static final String SCAN_CHANGELOG = "scan.changelog";
    public static final String SECURITY_PROTOCOL = "security.protocol";
    public static final String SASL_USERNAME = "sasl.username";
    public static final String SASL_PASSWORD = "sasl.password";

    public static final String SCAN_MODE_BATCH = "batch";
    public static final String SCAN_MODE_LOG = "log";

    @Config(key = BOOTSTRAP_SERVERS, desc = "Fluss bootstrap servers", defaultValue = "", nullable = false)
    private String bootstrapServers;

    @Config(key = METADATA_TIMEOUT_MS, desc = "Timeout for Fluss metadata RPCs in milliseconds",
            defaultValue = "60000", nullable = false)
    private long metadataTimeoutMs;

    @Config(key = SCAN_MODE, desc = "Fluss scan mode: batch or log", defaultValue = SCAN_MODE_BATCH,
            nullable = false)
    private String scanMode;

    @Config(key = SCAN_CHANGELOG, desc = "Whether to read primary-key table changelog", defaultValue = "false",
            nullable = false)
    private boolean scanChangelog;

    @Config(key = SECURITY_PROTOCOL, desc = "Fluss security protocol", defaultValue = "", nullable = true)
    private String securityProtocol;

    @Config(key = SASL_USERNAME, desc = "Fluss SASL username", defaultValue = "", nullable = true)
    private String saslUsername;

    @Config(key = SASL_PASSWORD, desc = "Fluss SASL password", defaultValue = "", nullable = true)
    private String saslPassword;

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public long getMetadataTimeoutMs() {
        return metadataTimeoutMs;
    }

    public String getScanMode() {
        return scanMode;
    }

    public boolean isScanChangelog() {
        return scanChangelog;
    }

    public String getSecurityProtocol() {
        return securityProtocol;
    }

    public String getSaslUsername() {
        return saslUsername;
    }

    public String getSaslPassword() {
        return saslPassword;
    }
}
